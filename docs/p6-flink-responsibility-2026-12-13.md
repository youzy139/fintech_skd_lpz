# P6-06 Flink 与 Python 职责审查

审查日期：2026-12-13。代码审查基线为 `v0.6.29` 准确提交 `3b405c3d5b44f8782378e9fb7d8960e364c25a0b`。本批是职责与发布口径调整，不修改 Java、Python、配置、API、回放算法或前端，也不混入工作区既有的检查点间隔和回放性能改动。

## 要求与结论

项目既有记录 `docs/v0.4.4-flink-caffeine.md` 载明，已直接读取赛题演示文稿：第 11 页“Flink 实时特征计算”和第 12 页“Redis 缓存 + 本地缓存（Caffeine）”属于统一要求。本批没有重新取得竞赛方答复，也没有邮件、工单或其他可追溯认可。

本批冻结 `flink-python-responsibility-v1`：

- **工程职责结论**：Java 只负责事件时间窗口、事件 ID 去重、迟到分流、Kafka 事务输出及 Checkpoint/Savepoint；金融特征、状态识别和确定性预警只由同一 Python 领域实现计算。
- **缓存结论**：Caffeine 只是易失去重加速层，未命中、驱逐或恢复后的冷缓存必须回源 Flink `ValueState`，不能成为另一个去重事实源。
- **外部合规结论**：竞赛方是否认可上述混合实现仍未确认，正式版的“Flink 实时特征计算”统一要求继续阻塞。工程职责清楚不等于该要求已经满足，不伪造外部确认。

## 实际数据路径

```text
Python 回放目录
  → Kafka 日事件
  → Java：当前会话/运行过滤、事件时间、1 日窗口、去重、迟到分流
  → Java：观测按资产代码排序、观测计数、窗口起止时间、Kafka 事务输出
  → Python Kafka/Flink 通道消费
  → 同一 HistoricalMarketReplay
  → Python 特征、walk-forward 状态与确定性规则
```

Java 的排序、观测计数和窗口元数据整理不计算收益、波动率、动量、趋势、相关性，不执行 StandardScaler、PCA、KMeans，也不生成市场状态或预警等级。输出主题名称中的 `features` 不改变其载荷仍是日窗口事件这一事实。

`docs/architecture.md` 第 4～6 节已把“Flink 完成特征计算、状态识别和预警”的早期目标表述改为上述当前实现；`docs/data-model.md` 原本即明确 Java 与 Python 的这一分工。

## ValueState 回源证据

- `DailyDedupWindow.open()` 创建 `seen-event-ids` 的 `ValueState<HashSet<String>>`，同时新建空的 `DailyEventDeduplicator`／Caffeine 缓存。
- `DailyEventDeduplicator` 只在热点缓存未命中时读取状态；状态写入成功后才填充热点缓存。持久状态中已存在的事件不会被当成新事件。
- `HotEventDedupCache` 使用“窗口 key + eventId”为有界缓存键，不进入 Checkpoint/Savepoint，不替代 Kafka 事务。
- `DailyEventDeduplicatorTest.coldCacheAfterRestoreStillUsesPersistentState` 用已含事件的持久状态和全新冷缓存验证重复事件返回 `null`，且实际读取状态一次。
- `hotDuplicatesSkipStateReadsAfterTheFirstWindowFiring` 验证只有已确认写入状态后的热点重复才跳过状态读取；冲突批次另有状态与缓存不污染测试。

## 本批复验

准确基线的后端契约测试命令：

```bash
python -m pytest -p no:cacheprovider -q \
  server/tests/test_flink.py server/tests/test_kafka.py
```

结果为 **17 项通过、0 项失败**，日志为 `server/data/p6-flink-python-contract-pytest-2026-12-13.log`。覆盖作业隔离、Savepoint、失效作业清理、Kafka 消费与提交等既有契约，不是本批新增算法测试。

Java 使用项目 `flink/Dockerfile` 的 Java 17／Maven 3.9.9 路径复验，命令为 `docker build -f flink/Dockerfile -t marketlens-flink:0.6.29-p6-review .`。构建在 `mvn -B -ntp dependency:go-offline` 阶段累计约 11 分钟无新日志后停止，未进入 JUnit、Shade JAR 或最终镜像完成阶段。因此本批 Java 复验结论为 **Maven 依赖准备阻塞**，不是测试失败，也不是测试通过；不能沿用历史 6 项测试冒充本次复验。原始日志为 `server/data/p6-flink-docker-review-2026-12-13.log`。另一次使用非项目 Maven 镜像的工作区尝试因镜像拉取超时，不属于本批有效业务证据。既有 `v0.6.29` 准确提交的远端 `flink` CI 已成功，但它是该提交发布时的远端构建证据，不替代这次本地复验。

## 边界与后续

- 本批没有新增生产代码，不升版；用户已明确授权本次纯文档提交与推送。P6-06 在清单中仅关闭工程职责审查，外部统一要求合规仍保持阻塞。
- 没有新跑真实三通道、故障恢复、持续吞吐或延迟测试。既有 P3 故障与三通道证据只作历史支持，不冒充本批复验。
- 若竞赛方不认可混合实现，须先重新评审架构和验收口径，再决定是否调整；不得为消除文字差异复制第二套 Java 金融算法。
- 下一步由团队取得可追溯答复；PDF、视频继续暂缓，不启动烧机，不恢复性能微调。
