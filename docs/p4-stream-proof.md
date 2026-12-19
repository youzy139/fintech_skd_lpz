# WebSocket 交付凭据与日终 WAL 复核

[v0.7.20](releases/v0.7.20.md) 收录的独立基准。使用全新无宿主端口隔离项目和新卷，沿用同一历史、八路计划和单路恢复探针。保持 5,000 ms Checkpoint、七分区位点、Flink 原事务副本、Savepoint、独立逐条审计、FULL 和发件箱不变。正式回放及 5174 不切换。P4 开放。

## 使用方式

在 [v0.7.19 的命令](releases/v0.7.19.md#复现与回退)上仅对独立驱动设置 `MARKETLENS_P4_STREAM_PROOF`。三种模式互斥，均须保留原始失败与当前版本的证据文件。

| 值 | 交付接收端 | 日终核对 |
|---|---|---|
| 未设置或 `0` | 原订阅 | 原 HTTP 双路全量分页与 WAL 快照 |
| `1` | 双路滚动凭据 | 先核对凭据，再执行原 HTTP 双路全量分页与 WAL 快照，逐页核对前缀摘要 |
| `wal` | 同一套双路凭据 | 同一只读事务扫描完整 WAL 快照与发件箱，重建消息核对实际交付，取消日终的两路 HTTP 全量分页 |

`1` 与 `wal` 均需 `--business-commit --incremental-audit --storage stream --journal worker --isolation process --audit process` 及独立模型进程。不与全量预热、PROVISIONAL 或 `--seal-pipeline` 叠加。恢复单独跑 `--restore`，去掉 `--runs 8 --prime --stagger --interval-ms 16 --burst 8`。每个项目最多一个 driver。变更模式后必须创建新的运行与证据目录。

## 证明边界

```text
FULL 原子写入 Journal + decision_outbox
├─ Nginx → PREVIEW WS   → 验证身份、连续 seq、各分区递增 offset → 滚动摘要
├─ Nginx → COMMITTED WS → 另验 event_id、epoch 和 receipt      → 滚动摘要
└─ 已可见 PREVIEW → HTTP 在线分页 → 独立进程逐笔数学复算 → 每 100 条回执

输入结束 → Kafka 两路输出逐条相等 → 原事务末尾、Checkpoint、位点、Savepoint
         → 独立审计进程排空、正常退出 → 每页双 WS 摘要与审计回执一致
         → 按模式完成全量 HTTP/WAL 对照或 WAL + 发件箱逐条核对
         → 原写者续租 → FINAL HTTP 空读 → FINAL WS 建连
         → 租约内完整重扫并原子 FINAL → 接收 FINAL → HTTP 回读 FINAL
```

每份凭据按审计逻辑页切分，页边界不要求与物理 WAL 文件、事务或模型批次对齐。接收端在每一路独立计算，保留当前页及各分区计数和最后位点，完整页写临时文件。日终将两路的页范围、分区起止位点、分区条数、单页及累计 SHA-256、COMMITTED 回执摘要与相应审计回执 SHA-256 汇入 `<run>.<epoch>.delivery.jsonl`。保留原 `*.audit.jsonl`、`*.samples.jsonl`、`*.lane.json`、`report.json` 和逐条 WS 证据检查。

同一通道出现重复、缺口、倒序、越界、任期或摘要错误立即失败，保留连续游标与异常区间。收到 1001 或无关闭帧的连接中断，每通道每任期最多重新订阅两次，沿用 Nginx 入口并从最后已验证的 `after` 继续。只补断开以来的后缀，计时不中断，绝不重发输入。应用错误和超时不获豁免。重连后首条仍须连续。恢复探针更换写者与审计进程，全量重验历史前缀，并使用新任期的审计回执重新核对跨页边界及最后一个未满页。

`wal` 通过独立只读连接同时查看 `previews`、`progress`、`service_checks`、`service_state` 和 `decision_outbox`。逐条重算发件箱回执并重建 COMMITTED 消息，对照真实订阅消息、PREVIEW 内容、Kafka 位点、分段摘要和独立复算，任何差异均阻止 FINAL。该模式继续扫描全部持久行，仍为 O(N)，节省的是重复 HTTP 序列化、传输、分页和解码。它不覆盖日终历史 HTTP 分页接口可用性，这部分由双跑和专门的接口回归证明。

## 读取测量结果

按路查看 `phases[].stream_proof`。其中 `proof_ms` 只计分段凭据核查和归档刷盘，在线摘要生成开销已经进入实际业务时延。`control_ms` 为双跑的 HTTP/WAL 原全量复核，`wal_ms` 为单快照逐条重建核对。两者仅在相应模式存在。`http_audit_ms` 只计日终分页与 COMMITTED 核对，`wal` 模式为零，在线独立审计 HTTP 和 FINAL HTTP 均保留。含 FINAL 的端到端时间仍按首条发送至 FINAL WS 实收计。

使用 `python server/benchmarks/p4_ladder.py <report.json> ...` 逐份离线核对同目录证据。只有同版代码、JAR、历史、输入与其他配置一致的组参与 `stream_proof_comparison`。旧双跑驱动仅记录 `final_publish_ms`，后续驱动按 `final_profile` 分出空读、建连、写者 finalize 和 WS 接收，并在可见时间之外单列 `after_visible_ms`。

## 首次双跑

2026-12-19，记录在本机 `server/data/rt25-protocol/proof/results/`。恢复组 `018e7395` 的 15 条前缀和 31 条完整结果均与双路交付、HTTP、WAL 和独立审计一致。持续组 `62560c5c` 以 4,000 条/s 计划运行 61 秒，八路共 244,096 条、2,448 页，交付清单合计 1,471,256 字节。全部清单与逐页审计回执匹配，封口待审为零。

逐路凭据核对 35.80～60.75 ms，原全量复核 32.99～36.42 秒，其中 HTTP 28.79～31.80 秒。此轮两者都执行，不能用差值表示实际日终提速。全程 COMMITTED p95 为 263.86 ms，高于 100 ms 门槛。恢复组不计入持续吞吐。
