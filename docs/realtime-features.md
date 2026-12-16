# v0.7.2 独立实时计算基准

代码对照固定为 [v0.7.1](releases/v0.7.1.md) 的 `d03ef4011395e628b8c6b8e67ec7d939273f38f0`。该提交首次远端 CI 的 Flink 任务失败，不能作为全绿候选。已通过 P1/P2/P3 的版本仍为 `v0.7.0 / fb53abf`。本批仅作为测试版。

## 测量边界

- 专用 Compose 项目只运行单节点 Kafka 4.3.2、Flink 2.2.1、JAR 上传和 Python 3.12 驱动，无宿主端口。每次创建独立主题、运行 ID 和消费组，输入、正常输出、迟到输出各一个分区。
- 输入为收盘价日批，每批一条 Kafka 消息，可含多个资产观测。结束控制消息只计入位点。发送方逐批等待幂等写入确认，接收方并行读已提交事务。每个窗口从序列化完毕、调用发送前计到消费者拿到消息，使用驱动进程同一单调时钟。吞吐从首次发送计到最后一个已提交窗口可读，含排空。启动至首次检查点、最终检查点、输入位点等待与 Savepoint 单列。
- 复用原作业的运行过滤、两日水位线、一日窗口、两日允许迟到、去重、迟到分流、5000ms 检查点和事务输出。基准只接受有序、每天一份完整面板的输入。检查完整日事件、窗口边界、观测数、顺序、提交位点及停止后两输出分区的尾部。额外窗口、迟到记录或缺失均使运行失败。恢复演练在一半输入后等待已闭合窗口，保留未闭合窗口，生成 Savepoint，复用同一运行 ID 从该状态继续。
- 只有显式启用 `--features`、专用会话和匹配运行的三个主题才进入 Java 特征算子。Flink 用键控状态保留上一价格面板和最近 20 个市场收益率。相邻面板均为正的同一资产参与对数收益均值及样本计数，缺失不补值。连续 20 个有效市场收益率按样本标准差乘以 √252 年化。算子计时包括读写状态，排除序列化、网络、窗口等待与事务提交。
- 只读数据按 `AssetRepository` 目录筛选 close，取指定起日后收盘价日期并集。首日无前值，不预热。合成负载含缺失和非正值。收到全部已提交结果后，Python 逐日独立计算参考列，容差 1e-12，并调用 `build_features_from_panels` 核对完整模型行（真实数据全区间，合成数据最多前 80 日）。原始价格不写入报告。
- 这里不计历史回放会话、模型训练、规则、持久化和 WebSocket。P4-02 仍按 Nginx 启动请求至首个可见结果计时。固定输入速率用于对照，不能据此推断吞吐上限。生产三通道继续使用同一 Python 领域计算器。

## 复现

在仓库根目录执行。先准备与上述提交一致的 `marketlens-backend:0.7.1` 和 `marketlens-flink:0.7.1` 本地镜像。两组共用同一驱动。每次用新项目名、新开发镜像名和新卷。以下为 PowerShell 示例。

```powershell
$project = 'mlrt-' + [guid]::NewGuid().ToString('N')
$env:RT_FLINK_IMAGE = "marketlens-flink:$project"
docker build -f flink/Dockerfile -t $env:RT_FLINK_IMAGE .
docker compose -p $project -f compose.realtime.yaml up -d upload
docker compose -p $project -f compose.realtime.yaml wait upload
docker compose -p $project -f compose.realtime.yaml run --rm --no-deps driver --features --days 100
docker compose -p $project -f compose.realtime.yaml run --rm --no-deps -v "./上科大数据合集/目标资产价格变量:/data/competition/目标资产价格变量:ro" driver --features --real-start 2020-01-01 --days 180 --restore
docker compose -p $project -f compose.realtime.yaml run --rm --no-deps -v "./上科大数据合集/目标资产价格变量:/data/competition/目标资产价格变量:ro" driver --features --real-start 2020-01-01 --days 1300 --days-per-second 20
docker compose -p $project -f compose.realtime.yaml stop
```

对照组换新项目名，指定 `$env:RT_FLINK_IMAGE = 'marketlens-flink:0.7.1'`，跳过构建并去掉全部 `--features`。本轮两组均先恢复后持续，未在同项目插入合成冒烟。无测试需要重置卷。失败时保留日志和卷，核对错误后用新运行重试。每次输出至 `server/data/realtime/<run>/` 下的 `report.json` 和 `events.jsonl`，后者记录逐日收发时间及特征摘要。对比前核对驱动和输入 SHA-256、运行模式及完整性。

## 2026-12-16 本机结果

同一 Docker Desktop，旧镜像 `marketlens-flink:0.7.1` 与本地开发镜像 `marketlens-flink:rt072-d16b` 各运行一次持续对照，分别用新项目和新卷。驱动摘要前缀 `0c584181b786`，持续输入摘要前缀 `49807542af9f`。区间 2020-01-01 至 2023-07-23，31 个收盘价资产，1,300 个日期，27,834 条资产观测，包含一条非正价格。每秒计划发送 20 个日批，实际发送跨度 64.98 / 64.95 秒。新建主题时出现临时分区 leader 未就绪告警，客户端自动重试。两组均核对 1,300 个窗口，缺失、重复、迟到均为 0。

| 指标 | 原版日窗口 | 日窗口加 Flink 特征 |
|---|---:|---:|
| 就绪含首检查点（ms） | 4558 | 3787 |
| 写入确认 p95（ms） | 1.59 | 1.49 |
| 发送到事务可读 p50 / p95 / p99（ms） | 2813 / 5016 / 5249 | 2822 / 5055 / 5254 |
| 算子 p50 / p95 / p99（ms） | 无 | 0.008 / 0.064 / 0.092 |
| 含排空的资产观测数/秒 | 397.89 | 397.86 |
| 含排空的窗口数/秒 | 18.58 | 18.58 |
| 最终检查点 / 输入提交等待 / Savepoint 停止（ms） | 260 / 4796 / 511 | 260 / 4796 / 511 |
| 输入提交位点 / 目标 | 1301 / 1301 | 1301 / 1301 |

1,300 日三列逐日一致，完整 Python 特征表有 1,240 行可对照。独立恢复组为 180 个日期、3,795 条观测，90 日后保存再恢复，三列逐日一致，完整模型可核对 120 行，两个阶段输入提交分别为 90 和 181。只验证了主动保存恢复。未覆盖故障注入、迟到修正、生产模型切换及多分区并发。

| 本地运行 | 对照组 | 特征组 |
|---|---|---|
| 180 日恢复 | `961465c5d1f64021aa82fcadc3b865ac` | `7b32b0140c4442da90a0f16aacf6b3cf` |
| 1,300 日持续 | `dc356474e0cf4f97a63ca6122437758f` | `f85f257093634b83be3eed7a968aee84` |

原始构建、回归和容器资源快照位于 `server/data/rt072-dec16/`。Kafka、JobManager、TaskManager 内存单次采样分别约为 349/836/704 与 348/836/730 MiB，不能视作峰值。此前合成对照首次运行的 PowerShell 输出重定向返回 1，但驱动写出了完整报告，最终表格只用真实数据重跑结果。

这里没有观察到提交可读延迟改善。五秒级分批可见与周期检查点相符，无法用局部算子时间代替事务提交延迟。要进一步定位，应按检查点关联窗口发出、事务完成及消费时刻。生产启用前还需明确字段类型、历史预热、缺日及迟到修正策略，并补齐动量、趋势、相关性与恢复故障对照。任何新结果在完成验收前均与生产输出隔离。
