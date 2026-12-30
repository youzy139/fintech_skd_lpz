# FEATURE_VISIBLE 热特征链路与容量基准

## 2026-12-31 当前提交复跑（归档口径）

2026-12-31 在 Windows 11 + Docker Desktop、可见 24 逻辑核、16 GiB Docker 内存的机器上，从 `v0.9.3` 提交 `7352885a1721305fe8b1aafa11c5871f535277d3` 重新构建镜像，并用**两个全新的隔离 Compose 项目和全新卷**分别重跑 `--profile latency` 与 `--profile throughput`。两档均为 8 路 × 39 个合成资产、20 秒计划输入、排除前 10 秒、Redis 批次 256；每轮 8 个并行作业的最终输入位点与目标一致、失败 Checkpoint 为 0、Savepoint 成功，全部输出逐键 `MGET` 回读一致。原始报告位于被 Git 忽略的 `server/data/feature-visible/<run>/report.json`：

| 档位 | 运行 ID | 记录 / 回读 | 全程完成吞吐 | 稳态完成吞吐 | 稳态 p95 / p99 | 稳态积压 |
|---|---|---:|---:|---:|---:|---:|
| 吞吐档 | `714316f2fa894e3299028b2e8f1e1c81` | 2,080,000 / 2,080,000 | 103,992.1 条/s | **104,054.8 条/s** | **39.42 / 77.72 ms** | 429→153 |
| 低时延档 | `c91bdd58824343388c8bed17f2dc3f5e` | 800,000 / 800,000 | 40,002.9 条/s | **40,000.0 条/s** | **2.29 / 3.14 ms** | 0→0 |

- 吞吐档在本次 20 秒运行的第 10～30 秒稳态窗口同时观测到稳态完成吞吐 104,054.8 条/s、稳态 p95 39.42 ms、稳态 p99 77.72 ms；稳态积压 429→153、不增长，**吞吐、p95、积压三项参考目标本轮均达到**。稳态窗口外仍有尾部：整轮 p95 95.34 ms、p99 283.28 ms、最大 446.81 ms，稳态最大 121.70 ms。
- 低时延档稳态完成吞吐 40,000.0 条/s、稳态 p95 2.29 ms、p99 3.14 ms，积压 0→0；吞吐参考目标未达到，p95 与积压两项达到。该档用于时延参考项，与高吞吐档分别验证。
- 两档输入计划分别为 8×13,000 条/s 与 8×5,000 条/s。按赛方答复，两档分别测试，不要求同一负载同时达标；高吞吐档用于吞吐参考项、低时延档用于时延参考项。本轮吞吐档在同一稳态窗口也低于 100 ms 的原始结果如实保留，但不把单轮结果写成长期或生产 SLA，也不据此关闭完整业务链路的 P4/P5。
- 归档记录源码提交 `7352885a1721`、驱动 SHA-256 `15f297e79f2b009f3bb1d3098aeb9fcb66799469e64084605988ab4c5c572674` 与 Compose SHA-256 `be1136f59e5f3fd58d2bcd4d32a8ece335b43d1a263ef2b6ca2a0cd5f755e974`；原始报告 SHA-256 分别为 `6a4bcd675e6fa0137ede55abe5468b982fbd03b46859a4233e4e31a80e90363a` 与 `a3a3692fd2ebe289c791d3ba4948f3a2c5ae22592291afddcedc46dd5e644933`。

## 2026-12-21 历史四轮（保留对照）

本批新增隔离的 `FeatureVisibleJob` 与 `RedisFeatureSink`，将“Kafka → Flink 增量特征 → Redis 可读”作为独立口径测量，不等待模型、预警或业务持久化。2026-12-21 在 Windows 11 + Docker Desktop、可见 24 逻辑核的单机隔离栈上完成最终四轮，均由当时驱动 `91c53d63ab18...` 产生。下表是历史测量，当前归档与前端默认证据以 2026-12-31 复跑为准：

| 轮次 | 计划输入与 Redis 批次 | 报告 ID | 记录与回读 | 全程完成吞吐 | 稳态完成吞吐（排除前 10 秒） | 稳态 p95 / p99 |
|---|---|---|---:|---:|---:|---:|
| 单条对照 | 8 路 × 12,500，批次 1 | `a01cd86157e146b0a7b811f676a7aee6` | 2,000,000 / 2,000,000 | 34,564.0 条/s | 37,018.9 条/s | 36,529.32 / 37,075.78 ms |
| 批次候选 | 8 路 × 12,500，批次 256 | `35da58259ded4982a450e8e76e26eaaa` | 2,000,000 / 2,000,000 | 99,990.7 条/s | 99,998.4 条/s | 97.26 / 125.18 ms |
| 吞吐轮 | 8 路 × 13,000，批次 256 | `9ceb0ab34a1c407faa48775293d96b5a` | 2,080,000 / 2,080,000 | 103,977.9 条/s | **104,003.8 条/s** | 590.90 / 641.95 ms |
| 延迟轮 | 8 路 × 5,000，批次 256 | `c903ffff1bc1460d8b06292783c6e6fd` | 800,000 / 800,000 | 39,999.98 条/s | **40,003.0 条/s** | **6.92 / 16.85 ms** |

- 同配置 A/B（20 秒、计划 100,000 条/s）：批次流水线将稳态完成吞吐从 **37,018.9** 提到 **99,998.4 条/s**，提升 **170.1%（2.70×）**；全程从 **34,564.0** 提到 **99,990.7 条/s**，提升 **189.3%（2.89×）**。104,000 计划轮相对单条稳态提升 **180.9%（2.81×）**。
- 吞吐参考值 >100,000 条/s 在 `FEATURE_VISIBLE` 口径的吞吐轮取得：稳态 104,003.8 条/s 持续 20 秒窗口（第 10～30 秒），稳态积压 493→487，不增长；整轮 2,080,000 条均最终回读一致。
- 端到端 <100 ms 在低负载延迟轮取得：40,000 条/s 负载下稳态 p95 6.92 ms、p99 16.85 ms，整轮 p95 82.44 ms；积压 102→72。
- 100,000 条/s 计划轮稳态 p95 为 97.26 ms（整轮 p95 116.34 ms），但稳态严格完成吞吐 99,998.4 条/s，略低于 100,000，不记为 >100,000。
- 104,000 条/s 吞吐轮的稳态 p95 为 590.90 ms，**没有证明在同一稳态负载下同时满足 >100,000 条/s 与 <100 ms**。这与赛方“允许分别测试”的答复一致，不能合并表述为单一同时达标结论。
- 四轮均逐路核对最终输入位点等于目标、失败 Checkpoint 为 0、Savepoint 成功、全部输出逐键 `MGET` 内容摘要一致。三份批次/延迟报告的 `reference_targets` 分别为：单条 `false/false/false`；100k 计划 `false/true/true`；104k `true/false/true`；40k `false/true/true`（顺序为吞吐、稳态 p95、积压不增长）。
- 压测驱动新增 `--profile throughput|latency`：前者选择 8 路 × 13,000、批次 256，后者选择 8 路 × 5,000、批次 256；`custom` 保持原默认参数。它只改变隔离压测的输入负载和批次，不改变默认业务回放、模型或持久化路径。

## 性能档位选择

驱动提供显式 `--profile`，把吞吐和时延两组结果分开验证。两档都使用 Redis 批次 256，区别是计划输入速率；赛方允许分别测试，不能把档位理解成同一负载下同时满足两个参考值。

| `--profile` | lanes × rate/lane | 计划输入 | Redis 批次 | 既有结果（20 秒，稳态第 10～30 秒） |
|---|---:|---:|---:|---|
| `throughput` | 8 × 13,000 条/s | 104,000 条/s | 256 | 2026-12-31：吞吐 **104,054.8 条/s**，稳态 p95 **39.42 ms** |
| `latency` | 8 × 5,000 条/s | 40,000 条/s | 256 | 2026-12-31：吞吐 40,000.0 条/s，稳态 p95 **2.29 ms** |
| `custom`（默认） | 未指定时 8 × 12,500 条/s | 100,000 条/s | 256 | 默认保持原参数；单条对照可显式指定 `--redis-batch 1`，不替代以上两档 |

例如在已经启动的隔离栈中分别运行（不与其他测试共用项目、主题或卷）：

```bash
docker compose -p "$project" -f compose.feature-visible.yaml run --rm --no-deps \
  driver --profile throughput

docker compose -p "$project" -f compose.feature-visible.yaml run --rm --no-deps \
  driver --profile latency
```

`--lanes`、`--seconds`、`--rate-per-lane`、`--assets`、`--redis-batch` 仍可用于自定义场景，显式参数会覆盖档位值；要复现上表，保持上述档位并不要追加覆盖参数。档位只存在于隔离的 `FEATURE_VISIBLE` 压测驱动，不进入默认业务回放、模型/预警持久化路径，也不是主站 API。赛方允许吞吐与时延分别测试，不要求吞吐量 >10 万条/s 的同时端到端延迟 <100 ms；面板并列保留两组结果与各自目标判定。

管理员在系统管理的“系统运行监控”页可以看到只读的“热特征性能档位”面板。它通过 `GET /api/system/feature-visible-profiles` 读取本机 `server/data/feature-visible/*/report.json`，为每个档位取最近一份完整报告，并列展示高吞吐档与低时延档，并可切换查看；面板同时显示吞吐、p95、回读数量、积压变化和各参考项目标是否达到。档位按钮只切换已保存报告的查看内容，**不会启动压测**，也没有修改默认业务模式。本机没有完整报告时，回退到随代码交付的[脱敏最终验收归档](../server/app/resources/feature_visible_profiles.json)并标明“仓库归档”；两者都没有时明确显示缺失，不填充旧数字。该接口在启用认证时仍受管理员权限限制，并且只返回白名单内的报告摘要，不返回完整时间线或任意文件内容。

## 赛题口径与边界

赛题任务二要求 Flink 实时特征、1 日窗口、Checkpoint/Savepoint、Redis 热特征，并列出吞吐、端到端延迟、特征计算和状态识别参考指标。根据团队 2026-12-21 转述的赛事方答复：

- 吞吐按标准化后的有效业务记录计数，以实时特征完成并成功输出为准，不等模型、预警和业务持久化。
- 端到端从进入 Kafka 到增量特征写入 Redis 可读；吞吐与延迟可分别测量。
- 状态识别可按窗口、状态版本或事件触发，不逐条重训或推断；窗口等待不计状态识别延迟。
- 冷启动、模型初始化和缓存加载不计稳态性能；指标是综合评价参考，不是硬性门槛。

因此将三个口径分开：`FEATURE_VISIBLE` 只证明热特征可读；`COMMITTED` 继续证明业务 FULL 持久化及双回执；`FINAL` 继续要求独立审计、事务副本、最终 Checkpoint、位点与 Savepoint。新结果不改写旧严格口径，也不据此关闭整个 P4。

## 如果从空白系统设计

```text
标准化适配器（schema、有限值、事件时间、event_id、版本）
  → Kafka（按独立市场/交易日/分片分区，键内保持顺序）
  → Flink 并行 Source
  → 资产键控状态：上一价格、收益、动量/趋势状态
  → 市场键控聚合：补偿求和、20 日市场收益环、两两协方差状态
  → 有界异步 Redis Sink（幂等版本键、流水线、背压）
       ├─ 热特征读取
       └─ 特征版本/窗口触发 Python walk-forward 状态与确定性预警
  → 异步业务持久化、审计与 Web 交付
```

资产级状态与市场级聚合分别扩展；同一市场要求严格逐修订顺序时，市场聚合仍是顺序点，应按独立市场/日期分片，而不是声称任意全局顺序可以并行。Redis 热路径不用 Kafka 事务提交作为可见屏障，但必须保留有界在途、Checkpoint、Savepoint 和恢复后的幂等写入。模型读取同一特征版本，按 1 日窗口闭合或明确的状态版本调度，不由 LLM 决定状态或预警。

## 本次实际实现

新增 `FeatureVisibleJob`，只用于独立合成基准：

1. 每个运行使用独立 Kafka 主题、消费组、Flink 作业和 Redis 前缀。输入与六列特征继续复用 `BenchmarkIncrementalJob.Day` / `IncrementalClose`。
2. 热路径 Checkpoint 保存当前算法游标，不累计完整原始输入账本。原严格作业仍保留原账本、冲突检测、Kafka 预览与事务双 Sink。轻量游标对旧序号重试只去重、不保留完整历史冲突检测，不能直接替换正式回放账本。
3. `RedisFeatureSink` 使用单写者线程、4,096 条有界队列和可配置 1～1,024 条流水线。每条在同一连接先 `SETEX` 后 `PUBLISH`；通知只说明 Redis 已执行 SET，不能说明模型或业务结果已提交。
4. Redis 键包含运行 ID 和完整输出 SHA-256，恢复重试相同内容具有幂等性；这不是 Redis 事务级 exactly-once。隔离键 TTL 为 300 秒。
5. Checkpoint 会等待此前接收的 Redis 流水线完成。正常关闭由最终 Checkpoint 和 Savepoint 验证；Java 序列化专项覆盖游标重建，不能代替真实故障接管。
6. 驱动每个运行使用独立进程，分别持有 Kafka producer、Redis 订阅和回读连接；两级 `multiprocessing.Barrier` 确认全部 seed 已确认且共同起点写入后才发送业务记录。Kafka producer 使用 `acks=all`、幂等、1 ms linger；负载编码使用与 `_encode(quote(...))` 逐字节一致的快速规范化 JSON。
7. 驱动从调用 Kafka 发送前计时到收到 Redis 通知，最终逐键 `MGET` 并复核内容摘要。逐条检查事件身份、顺序、六列结构和有限值；数值算法一致性由同一 Java 参考路径的专项测试覆盖，本驱动不是独立金融算法审计。
8. 报告分别列出 offered load、全程与稳态完成吞吐、积压时间线、`backlog_at_start/end/change`、`remaining_records_after_window`、Kafka ACK、算子耗时、p50/p95/p99、最终位点、失败 Checkpoint 和 Savepoint。20 秒及以上运行排除前 10 秒；`remaining_records_after_window` 包含稳态窗口结束时尚未发送的尾部，不等同于“已发送未可见”的 `backlog_at_end`。
9. 报告中的 `steady.offered_per_s` 是稳态窗口内实际发送速率。开放环调度在落后后会追帧，窗口内实际发送可略高于配置速率；因此同时记录计划速率、实际发送、起止积压与剩余尾部，不能只看单个吞吐数字。

## 失败留档与修正

以下轮次保留在证据目录，不计入最终通过表：

- 首次单路冒烟 200/200 条回读成功，但新消费组首次查询协调器出现 `GroupCoordinatorNotAvailableError`，整轮失败。驱动增加最多 6 次有界指数退避，失败报告保留；修正后在新栈完整通过，协调器重试 1 次。
- 8 路 100,000 计划、单进程驱动轮实际发送仅约 15,000 条/s、计划迟滞 p95 约 31.85 秒、驱动 CPU 约 57.6 秒；批次 256 对照同样约 15,169 条/s，说明受驱动单进程限制。之后改为每路独立进程并重新做 A/B，受限轮不作为 Redis 或 Flink 上限结论。
- 16 路首轮 TaskManager 报 `OutOfMemoryError: Metaspace` 并退出，作业无资源重启；保留失败证据后，在隔离编排中显式配置 2 GiB 进程内存与 512 MiB Metaspace，新栈复跑 16 路完整结束但吞吐为 72,921.8 条/s，未优于 8 路。最终基线仍使用 8 路吞吐与延迟轮。
- 30 秒 100,000 计划诊断轮（旧驱动哈希，仅作诊断）出现追帧，稳态窗口内实际发送 100,962.8 条/s、完成 104,290.35 条/s；因开放环追帧不等于固定输入平台，最终文档改用 20 秒同配置吞吐轮和 104,000 计划轮，并把起止积压单列。

## 隔离复现

在仓库根目录，使用新 Compose 项目和新卷，不开放宿主端口。先检查磁盘与现有容器，不清理旧证据。`compose.feature-visible.yaml` 的 TaskManager 为 16 槽、2 GiB 进程内存和 512 MiB Metaspace，以覆盖 16 路失败留档后的配置；8 路运行不受影响。

```bash
export RT_FLINK_IMAGE=marketlens-flink:feature-visible
export FV_DRIVER_IMAGE=marketlens-backend:feature-visible
docker build -f flink/Dockerfile -t "$RT_FLINK_IMAGE" .
docker build -f server/Dockerfile -t "$FV_DRIVER_IMAGE" .

# 每次更换 project；结果目录按运行 ID 分开，不覆盖历史报告。
project=mlfv-single-$(date +%s)
docker compose -p "$project" -f compose.feature-visible.yaml up -d upload
docker compose -p "$project" -f compose.feature-visible.yaml wait upload
docker compose -p "$project" -f compose.feature-visible.yaml run --rm --no-deps \
  driver --lanes 8 --seconds 20 --rate-per-lane 12500 --redis-batch 1
docker compose -p "$project" -f compose.feature-visible.yaml down

project=mlfv-batch-$(date +%s)
docker compose -p "$project" -f compose.feature-visible.yaml up -d upload
docker compose -p "$project" -f compose.feature-visible.yaml wait upload
docker compose -p "$project" -f compose.feature-visible.yaml run --rm --no-deps \
  driver --lanes 8 --seconds 20 --rate-per-lane 12500 --redis-batch 256
docker compose -p "$project" -f compose.feature-visible.yaml down

project=mlfv-throughput-$(date +%s)
docker compose -p "$project" -f compose.feature-visible.yaml up -d upload
docker compose -p "$project" -f compose.feature-visible.yaml wait upload
docker compose -p "$project" -f compose.feature-visible.yaml run --rm --no-deps \
  driver --lanes 8 --seconds 20 --rate-per-lane 13000 --redis-batch 256
docker compose -p "$project" -f compose.feature-visible.yaml down

project=mlfv-latency-$(date +%s)
docker compose -p "$project" -f compose.feature-visible.yaml up -d upload
docker compose -p "$project" -f compose.feature-visible.yaml wait upload
docker compose -p "$project" -f compose.feature-visible.yaml run --rm --no-deps \
  driver --lanes 8 --seconds 20 --rate-per-lane 5000 --redis-batch 256
docker compose -p "$project" -f compose.feature-visible.yaml down
```

## 限制与未完成

- 仅单机 Docker Desktop 隔离合成负载：每条运行一个作业、1 分区、单日 60 个历史价格面板和 39 个资产，每个修订连续变化；不是正式多日/多市场实时流，不读取赛题原始行情、账号或生产卷。
- 仅在 20 秒运行的第 10～30 秒观察稳态，不证明长期持续、资源上限、跨节点扩展、并发生产或多副本高可用。16 路在 24 逻辑核主机上出现 Metaspace 限制并已提高配置，仍不证明该主机可线性扩展。
- `FEATURE_VISIBLE` 明确排除模型推理、预警、SQLite/Outbox 持久化、独立审计、Flink 事务副本和 FINAL；不关闭 P4，也不改变正式历史回放或 Web 站点。
- 只完成正常最终 Checkpoint/Savepoint 与 Java 游标序列化专项；未完成故障注入、进程接管、Redis 故障/重启恢复、Kafka 重放恢复和跨节点验证。Redis 幂等键只覆盖相同内容重试，不提供事务级 exactly-once。
- 单条对照与批次候选使用同一负载和最终驱动；但不同主机、赛方尚未确定的服务器规格、JVM 预热和并发干扰都可能改变绝对值。不得把本报告外推为赛方服务器保证值或正式金融效果。
- 本批没有实现两级并行市场聚合、自动状态触发、生产 Redis 热键切换或状态/预警延迟专项；这些仍是后续开发项。
