# FEATURE_VISIBLE 状态触发、确定性预警与异步持久化链路

2026-12-21。本文件记录在 v0.7.23 热特征基准上的本地扩展（待验收，尚未升版或推送）：把 Flink 热特征输出接到“闭合窗口/状态版本触发 → walk-forward 状态识别 → 确定性预警 → 异步 SQLite WAL + Outbox”。

## 链路与边界

```text
Flink FeatureVisibleJob
  ├─ 每条行情修订 → IncrementalClose 六列特征 → Redis events（v0.7.23 路径不变）
  └─ state_trigger（校验 feature_seq 等于当前游标且 state_version>0）
       → 携带当前 features 快照 → Redis state-triggers 通道
       → StateTriggerWorker（仅订阅触发通道，不逐条解析特征流）
       → WalkForwardRegimeSession.predict_latest（market_core 唯一模型）
       → generate_latest_alerts（HIGH_VOLATILITY / HIGH_CORRELATION / REGIME_CHANGE 纯规则）
       → DecisionStore 有界队列 + 独立写线程：SQLite WAL + synchronous=FULL
           同一事务写 decisions 与 outbox；重复触发幂等，不重复建行
       → Redis state-decisions 通知，状态可在持久化前被观察
```

- 状态识别复用 `market_core.models.regime.WalkForwardRegimeSession`，预警复用 `market_core.models.alerts.generate_latest_alerts`；没有第二套算法或 LLM 判断。
- 状态历史为 650 个合成工作日特征（最少 504 个有效特征日，训练窗口 756，每 63 日重训，3 簇，随机种子 42）；预警参数为 `volatility_quantile=0.9`、`correlation_quantile=0.9`、`minimum_history=60`、`regime_change_enabled=true`，规则版本确定性为 `rules-7aaaeab82c7ce2a5`。
- 一个闭合日只接受一个状态版本；重复相同 `(run, day, state_version)` 不重新推理，发布 `duplicated=true` 的去重决策，SQLite 决策与 Outbox 仍各只有 1 条；不同 `state_version` 冲突拒绝。
- `DecisionStore` 的 `submit()` 只入有界队列，SQLite 写入在独立线程执行；决策在持久化之前即可发布，驱动另外等待持久化并在只读连接核对 `decisions` 与 `outbox` 内容完全一致。
- 仅使用 `FeatureVisibleJob` 的隔离合成输入与独立 Redis 前缀；默认 `docker-compose.yaml`、正式历史回放、API 和 P4 COMMITTED/FINAL 链路都没有切换。

## 真实隔离栈实测

`compose.feature-visible.yaml` 新增 `chain-driver` 服务；在全新项目 `mlfc-chain-20261221-1` 和新卷上运行 `marketlens-flink:fv-chain`，每轮 3 条合成行情 + 2 个相同触发（验证去重），20 秒级以内完成：

| 轮次 | 报告 ID | 触发→状态就绪 | 触发→预警就绪 | 触发→决策可见 | 状态计算 | 预警计算 | 决策收到→持久化确认 |
|---|---|---:|---:|---:|---:|---:|---:|
| 1 | `f300eb47472c4f02a554c18700f02467` | 50.30 ms | 51.50 ms | 53.50 ms | 1.26 ms | 1.20 ms | 11.38 ms |
| 2 | `1270c54d38a445d788e9a7b401008944` | 58.21 ms | 59.44 ms | 61.52 ms | 1.53 ms | 1.23 ms | 8.65 ms |
| 3 | `e455a94bea4b4fb99f19cfa377149e4a` | 51.95 ms | 52.94 ms | 55.31 ms | 1.10 ms | 0.99 ms | 7.55 ms |

三轮均核对：`feature_records=3`，最后一条热特征在 Redis 可读；触发特征摘要与最后可见特征一致；3 条确定性预警、规则版本一致；重复触发 `duplicated=true`；SQLite `decisions=1`、`outbox=1` 且载荷一致；最终 Kafka 输入位点 `6/6`（seed + 3 行情 + 2 触发）；4 次 Checkpoint 失败 0；Savepoint 成功。原始报告在 `server/data/feature-visible/state-chain-<run>/report.json`（被 Git 忽略）。

## 多日连续运行与正式服务接入

- Flink `FeatureVisibleJob` 在遇到下一天的新 seed 时创建新的有界日游标，要求 seed 日期严格递增；同一日重复/逆序 seed、旧日触发或错误 `feature_seq` 均拒绝。Python `SyntheticStateEngine`、驱动和 `DecisionStore` 已支持连续多日。
- 2026-12-21 在全新隔离项目 `mlfc-multiday-20261221-1` 运行 `--days 3 --assets 3 --quotes 3 --triggers 2`（同一 Kafka 主题、同一 Flink 作业、同一 run）：2020-04-20/21/22 共 9 条特征输出、9 条逐日特征全部可在 Redis 读回、3 条决策、3 条 Outbox；每天 2 个重复触发均去重；每日触发→状态就绪 98.40/91.31/82.19 ms，触发→决策可见 102.04/92.72/83.39 ms，每日 3/2/2 条确定性预警；最终输入位点 18/18、4 次 Checkpoint 失败 0、Savepoint 成功。报告：`server/data/feature-visible/state-chain-b406b1ba2ace43dcbfa60703c4023ada/report.json`。
- 正式服务集成：新增 `server/app/services/hot_state.py`（`HotStateEngine` 直接使用 `MarketService.initialize` 保留的真实特征历史、walk-forward 会话与规则配置；`DecisionStore` 为有界异步 SQLite WAL + Outbox；`HotStateRuntime` 订阅 Redis 触发模式并发布决策），默认 `docker-compose.yaml` 的 `feature-service` 设置 `HOT_STATE_ENABLED=true`，默认部署启动该后台消费者；API 新增 `GET /api/hot-state/decisions`（经主后端代理到 feature-service，沿用 JWT/资产范围鉴权）。它不修改正式历史回放状态表，只在独立热状态决策/Outbox 存储中记录。
- 默认栈实机注入：在项目 `ml-compose-0723` 重启后的 feature-service 容器内向真实 Redis 发布未来交易日 `state_trigger`（状态日 2026-05-01，合法六列特征），正式 `HotStateRuntime` 完成 walk-forward 状态与确定性规则并异步写入 `hot_state_decisions.sqlite3`：`decisions=1`、`outbox=1`、规则版本 `rules-7aaaeab82c7ce2a5`；重复发布同一触发后仍为 1/1，幂等去重生效。首次注入因验证样例把 `sample_count` 传成浮点而被严格校验拒绝，之后以整数重试验证通过；失败没有进入决策/Outbox。
- 限制：当前多日仍是合成 3 日，不是长期真实行情；多日 seed 的 60 日历史由驱动提供，Flink 不保存跨日原价面板，不能描述为生产多日滚动状态缓存；默认服务集成只验证了单条触发与重复触发，尚未替换正式历史回放状态表或完成 API 鉴权令牌端到端测试。
- 状态延迟是本机隔离栈的观测值；未覆盖模型重训边界、模型冷启动、Redis/Kafka 故障、进程接管、SQLite 损坏恢复、多节点或正式服务器。
- 未来 1 日窗口的真实 Flink 事件时间水位线/窗口闭合尚未接入默认系统；当前用显式 `state_trigger` 控制记录表示已闭合状态版本，符合赛方“状态版本更新/事件驱动触发”的允许方式，但不能描述为已实现生产多日窗口。
- 异步持久化是本地 SQLite 决策 + Outbox；Outbox 尚未接入外部消息/WebSocket 分发，也未切换正式回放持久化。
- 3 条预警只证明确定性规则执行和复制一致性，不表示金融预测准确率或预警效果。

## 复现

```bash
export RT_FLINK_IMAGE=marketlens-flink:fv-chain
export FV_DRIVER_IMAGE=marketlens-backend:fv-dev
project=mlfc-chain-$(date +%s)
docker compose -p "$project" -f compose.feature-visible.yaml up -d upload
docker compose -p "$project" -f compose.feature-visible.yaml wait upload
docker compose -p "$project" -f compose.feature-visible.yaml run --rm --no-deps \
  chain-driver --assets 3 --quotes 3 --triggers 2
docker compose -p "$project" -f compose.feature-visible.yaml down
```

单元测试：`server/tests/test_hot_state_chain.py`（4 项）与 `flink/src/test/java/com/marketlens/flink/FeatureVisibleJobTest.java`（5 项，含状态触发校验）。当前工作树完整后端回归为 **2,119 项通过、1 项跳过，分支覆盖率 82.01%**（741.73 秒），Flink Java 全量 55 项通过；这些是本地验证，扩展尚未提交或合并，不替代远端 CI 或正式版验收。
