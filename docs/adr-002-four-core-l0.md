# ADR-002 四核 L0 十万条/s 容量决策

**状态为 No-go，实验归档。** 在四个逻辑核和本次部署条件下，保留逐条业务记录及来源证明、同步 SQLite `FULL`、WAL 恢复和独立可重建回执的现有架构，缺少可验证的十万条/s 路径。本决策限于已测架构与资源约束。编译运行时、更大 Kafka 批和其他存储架构的容量均待实测。研发回到 [v0.7.22 基线](releases/v0.7.22.md)，提交为 `b140f0e8b69b858fdfc6edb5f52c98b7dfabe39c`。

## 实际链路与口径

八路计划发送 → Nginx WebSocket → 校验与规范化 → Kafka 幂等生产与 `acks=all` → `read_committed` 逐条原文及位点核验 → 有界队列 → 每路单写者 SQLite `FULL` 原子写 Journal、连续位点和 Outbox → 逐原始批交付、客户端核对后释放额度。每路最多 128 条未核对记录。原型以已核对的 L0 持久化回执为终点。完整业务还包括模型、独立数学审计、Flink 事务副本与 FINAL。

- Kafka、Nginx、Driver 的 `cpuset.cpus.effective` 共用 `0–3`，每容器 `cpu.max=400000 100000`。发送端在 `4–23`，单独计量发送时钟和 CPU，仍与后端共享宿主内存及存储。每轮在无宿主端口的新项目、新卷和新主题运行。证据保留 Docker inspect、容器内实际线程亲和性和 cgroup 用量、限流及 VM steal。
- 稳态 CPU ms/条取同一窗口的后端 cgroup CPU 增量除以有效 `FULL` 记录数，60 秒和 120 秒轮分别用后 50 秒和后 110 秒。冷启动单列。实际发送至核对和计划发送至核对分别统计，欠发、未核对以及尾部排空均单列。速率按业务记录计，Kafka 消息数另列。

## 实测容量边界

| 计划负载 | 可重复的结果 | 容量判定 |
| --- | --- | --- |
| 10,000 条/s | 独立写者两轮 60 秒无探针各核对 60 万条。实际最慢路 p95 为 22.61～47.96 ms，计划至核对全程 p95 为 27.71～53.18 ms。稳态全栈 0.16462～0.17192 CPU ms/条。 | 可重复完成的 L0 档。早期 120 秒轮出现尾部停顿，保留在原报告中。 [事务归因](../server/data/rt30/lab/docs/p4-four-core-profile.md) · [首轮容量及失败](../server/data/rt30/lab/docs/p4-four-core.md) |
| 15,000 条/s | 最终 A→B→B→A 四轮各 120 秒，各核对 180 万条。批量 Kafka 两轮实际最慢路 p95 为 35.25 和 67.17 ms，计划最慢路 p95 为 40.38 和 142.87 ms。 | 实发后能持续处理。计划发送口径跨轮波动，未稳定满足 100 ms。 [最终矩阵](../server/data/rt30/lab/docs/p4-four-core-binary-kafka.md) |
| 25,000 条/s | 批量 Kafka 三轮 60 秒均欠发。关闭事务探针后，核对约 22,169 条/s，仍有 163,312 条未发，计划至核对 p95 为 6.25 秒。 | 已超出持续能力。完成速率含尾部核对。同档只跑 B，消息粒度的对照结论取自 15,000 档。 [逐轮 CSV](../server/data/rt30/lab/docs/p4-four-core-binary-kafka.csv) |

## 为什么停止当前路线

| 实验 | 收益、代价与处置 |
| --- | --- |
| 独立写者 | FULL 期间接入可继续收帧，10,000 档接入定时器迟滞 p95 从 5.65～6.36 降至 1.14～1.16 ms。CPU 平均增加约 12%，15,000 档仍有写队列积压。 [独立写者复验](../server/data/rt30/lab/docs/p4-four-core-writer.md) |
| 同路最多两批、零等待 group commit | 记录/同步从约 15.44 升至 16.71～17.79，常规 WAL 同步下降 7.7%～13.1%。分页面复测显示多数事务仍是单批，组表及其索引增加 WAL 写入，少量双批的页摊销不足以抵消。保留为默认关闭的 L0 候选。 [合组对照](../server/data/rt30/lab/docs/p4-four-core-group.md) · [WAL 写放大](../server/data/rt30/lab/docs/p4-four-core-wal.md) |
| 入口规范字节复用 | 业务 JSON 编码从三次降到一次，接入线程净省约 0.004 CPU ms/条，约为此前全栈成本的 2.7%。延迟没有稳定改善。 [字节复用配对](../server/data/rt30/lab/docs/p4-four-core-codec.md) |
| 同帧按分区封装二进制 Kafka 消息 | 平均 2.95 条/消息，最大 7 条。物理消息数下降 66.1%，value 总字节增加 16.0%，broker CPU/业务条只下降 0.5%～1.1%。该配对无法单独分离字节成本、消息固定成本与现有 Kafka 协议批处理的影响。 [批量 Kafka 配对](../server/data/rt30/lab/docs/p4-four-core-binary-kafka.md) |

25,000 档关闭探针后约用 2.86 核，FULL 仍占单路稳态墙钟约 86%。同档带探针的两轮中，常规 WAL 同步与 SQLite 自动 Checkpoint 合计占 `COMMIT` 墙钟约 94%。15,000 档的独立事务归因显示平均 `COMMIT` 墙钟约 6.5 ms，线程 CPU 约 0.25 ms。同步 I/O 已经限制写者服务速率，减少 Driver CPU 仍须面对这个独立瓶颈。 [事务归因](../server/data/rt30/lab/docs/p4-four-core-profile.md) · [带及不带探针复验](../server/data/rt30/lab/docs/p4-four-core-binary-kafka.md)

15,000 档批量路径全栈约 **0.156 CPU ms/条**，约为四核按 70% 利用率规划的 **0.028 CPU ms/条**的 **5.6 倍**。此前 10,000 档无探针时 Kafka 与 Nginx 合计约 0.0285～0.0300 ms/条，已经接近或超过该预算。这些是各自测量负载下的成本。由于原型同时遇到 CPU 预算缺口与同步持久化上限，当前条件下结束扩大 Kafka 批、Python 微调和编译运行时验证。L1、重型版本频率和版本审计未进入实施。 [10,000 档成本](../server/data/rt30/lab/docs/p4-four-core-profile.md) · [最终 CPU 对照](../server/data/rt30/lab/docs/p4-four-core-binary-kafka.md)

## 归档与主线

- `codex/p4-four-core-l0` 工作树作为历史参考。实验开关默认关闭，候选代码留在隔离树，未纳入 v0.7.22。最新证据目录为 `D:/MarketLens-P4/rt36-fourcore-kafka-batch-b140f0e`，其中含失败轮次、逐轮代码快照、`batch-matrix.csv`、`reproduce/` 和 `manifest.json`。清单含 1,239 个文件，5,114,533,355 字节，清单本身的 SHA-256 为 `513c769c6dd95f3ebe4de5b95ee572a80624e02498aec98ab8ea5ebbc76e2127`。最后一轮系列专项 142 项通过，八轮核对 11,084,864 条实发记录和 692,827 批回执，实发范围内丢失、重复、越序和内容冲突为 0。最新实验未执行全项目 CI。 [复现与原卷重开](../server/data/rt30/lab/docs/p4-four-core-binary-kafka.md)
- **先修新栈首次 Flink Checkpoint 时序。** 两个新栈分别有 4 和 2 个作业在聚合、Sink 尚未运行时触发 Checkpoint。对齐 slot、算子 `RUNNING` 和首次触发时钟，保持 5,000 ms 周期并保留所有 Checkpoint 结果。 [启动诊断](p4-post-ack.md#启动和部署)
- **再修每路前 128 条额度释放。** 以原有 PREVIEW、COMMITTED 核对后按序释放为终点，测量读帧、Source 到快速副本、双路核验、写者和落盘后交付。保持原额度，把计划迟滞和实发延迟分开。 [首批诊断](p4-post-ack.md#首批为什么会卡住)
- **补齐发布阻塞的恢复场景。** 在隔离栈分别复验协调器与写者同时退出、在途 `COMMIT` 结果不明确。等待旧租约到期并确认旧写者退出后，从实际 Journal、位点和 Outbox 核对持久前缀。已提交时重建回执，确认未提交后才按原顺序重试写入请求并沿用原 Kafka 位点，无法确认则停止。核对重复、缺口、审计、最终位点和证明。 [v0.7.22 恢复边界](releases/v0.7.22.md#验证与限制)
- 从干净的 v0.7.22 工作树重新构建镜像，在独立新栈完成多轮八路 4,000 条/s。首三秒、稳态、全程和最慢一路分别核对，保留计划时钟、原始失败、全部 Checkpoint、Savepoint、独立审计和 FINAL 凭据。4,000 档多轮稳定后再测 6,000、8,000 档。101 用户经真实入口混合读写、Redis 和前端加载各自复验。 [P4 验收清单](v0.9.0-candidate-acceptance-checklist.md#5-p4性能容量与真实入口复验)

## 重启十万档的条件

先确认赛事统计终点与单位（业务记录、Kafka 消息、特征、COMMITTED 或 FINAL）、持续时间和冷启动口径、要求的延迟分位、逐条持久化与可见性、审计粒度、允许的存储组件及硬件和节点数。四核十万档研发退出 v0.7.22 后续迭代范围。P4 继续按验收清单跟踪。 [P4 验收清单](v0.9.0-candidate-acceptance-checklist.md#5-p4性能容量与真实入口复验)

至少有一项约束实质改变后再评审。允许替换同步 SQLite FULL 时，评估分区追加日志或 LSM，重新证明原子提交和恢复。允许更多 CPU、NVMe 或多节点时，评估按市场或资产分区。若计数终点仅是接入或特征，单列轻量路径容量。若允许版本化模型和批量或快照回执，分别验证过程预警完整性、状态新鲜度和回执可重建性。
