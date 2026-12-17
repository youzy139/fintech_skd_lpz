# Flink 事务输出延迟专项

## 追加实验：单任务内直接传递窗口

2026-12-17，在独立无端口项目 ml-chain-d17b 复用下文同一批行情、保留期和测量口径，先运行一次 `--visibility hint`，再运行一次 `--visibility hint --chain-windows`。两者共用新 JAR（SHA-256 `8fc9f0555117120066f2aad2e8330a630bfb7cac2452991e3bf910f65e46504e`）。不与下文的周期对照合并。

仅在已验证的探针作业中且窗口和滚动算子均为单并行度时，所有记录天然位于唯一子任务。此时可用 Flink 的 `DataStreamUtils.reinterpretAsKeyedStream` 直接传递窗口，保留按运行编号访问滚动状态的方式。原日窗口按运行和日期分组的逻辑、乱序与迟到处理、检查点、事务及关闭屏障不变。其他并行度禁止开启。省略 `--chain-windows` 可回到先前的实验拓扑。

| 指标，耗时单位 ms | 原链路 | 直接传递 |
| --- | ---: | ---: |
| JobManager 返回的执行图顶点数 | 6 | 4 |
| 窗口发出至特征算子开始 p50 / p95 / p99 | 104 / 110.45 / 111.69 | 0 / 0 / 0.69 |
| 2020 / 2018 各自首条输入到已提交读取 | 541 / 469 | 517 / 312 |
| 全日输入到已提交读取 p50 / p95 / p99 | 4881 / 9734 / 9735 | 4788 / 9944 / 9945 |
| 算子结束至检查点触发中位数 | 4579 | 4613 |
| 就绪 / 最终检查点 / 位点等待 / 保存停止 | 5551 / 264 / 4294 / 518 | 4566 / 259 / 4291 / 509 |

JobManager 执行图确认两个分支都合并了日窗口与滚动计算，毫秒级窗口传递测量最大为 1 ms，表中 0 表示在同一毫秒内。每组仅一次作业、两条首日结果和 32 条正常输出，先后顺序可能影响冷启动。全日 p95 上升，仍以等待后续日期和周期检查点为主。没有证据证明整体稳定提速，建议只保留独立实验。若进一步验证，可把首批待提交提示扩展到有明确边界的后续突发批次，先限制全作业追加次数，再同时验证检查点 I/O、吞吐和故障恢复。共享分区还需解决事务控制记录与多运行混合时的歧义。

两次各完成 7 个检查点，两个输入组分别 19/19、20/20，停止后各输出分区无多余结果。合计 64 日经 Flink 供给及 Python 核对，0 日回退，各组 17 + 13 条预警、各分支 1 条迟到。本轮未单独复测新拓扑的保存恢复或多节点。Java 25 项、打包、Python 专项 92 项及实验 Compose 配置通过。独立栈已停止。对照及改动后证据分别为 `server/data/rolling/txn-4d9b608b34c445669a3f18873bf583bb/` 和 `server/data/rolling/txn-8d9ea93801ce4b6e9ec82dada193f4e3/`，实测执行图见 report.json 中 jobs 的 vertices。日志在 `server/data/txn-chain-d17/`。

## 周期与追加检查点对照

2026-12-17，基于 v0.7.8（3ccb603）和未发布的[双运行常驻实验](resident-replay.md)。使用同一台 Windows Docker Desktop、独立项目 ml-txn-d17a、Kafka 4.3.2、Flink 2.2.1、Python 3.12、本地 Java 21 以 release 17 打包。项目不映射宿主端口，复用现有镜像。实验已停止，卷和日志保留。没有改动生产管线、部署或原站点数据。

## 结论

首条结果的大部分等待发生在滚动算子结束至下一次检查点启动之间。只在已观察到首批待提交数据时申请一次额外检查点，将这一段中位数从 4427.5 降至 71.0 ms。首条输入至已提交结果读取的中位数降低 89.8%。全日中位数仍约 4.9 秒，两个输入组的收尾提交仍需约 4 秒。建议保留为隔离实验。生产开关、5000 ms 周期、1000 ms 最小暂停和最终提交屏障保持原样。

| 真实数据，两轮每组，ms | 周期 p50 | p95 | p99 | 追加 p50 | p95 | p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 首条输入到 read_committed，4 条每组 | 4762.75 | 4957.43 | 4960.27 | 485.93 | 542.26 | 544.99 |
| 全日输入到 read_committed，64 条每组 | 4896.14 | 19816.01 | 19848.91 | 4892.25 | 9792.97 | 9927.18 |
| 全日滚动算子，64 条每组 | 0.39 | 1.60 | 20.98 | 0.53 | 1.46 | 19.81 |

同一作业的两个分支共享检查点，样本相关。表中分位数使用 NumPy 线性插值，仅描述这批小样本。每个分支的首条输入在作业就绪后发送。计时排除会话创建、作业就绪、Python 模型、持久化及 WebSocket，无法据此判断生产回放提速或关闭 P4。追加组首条 p95 仍比 100 ms 高约 442 ms，持续吞吐、API 和混合实现外部认可均未复验。

## 如何测量

1. 只读加载真实目标资产，沿用 2020 和 2018 年 4 月 12 至 27 日、39 个资产、两条隔离分支的实验。第 3、4 日乱序，第 5 日重复，各发送一条已经迟到的第 1 日。早年分支先收到外部运行的未来结束信号。每分支首批 8 日可闭合 5 日，随后补发其余日期及自身结束信号。全日耗时包含跨批等待和人为安排的分支间隔。
2. 基准参数 `--visibility periodic` 和 `--visibility hint` 均给已验证隔离的双运行作业传入 `--benchmarkTransactionVisibility true`。窗口完成去重和观测检查、即将发出事件时记录当前水位线和机器时间。滚动算子通过单调时钟测量从构造输出、读取托管状态到特征计算和状态更新的耗时，排除最后的 JSON 序列化。探针使用独立事件子类，未改写原事件类、滚动状态结构或生产消息。
3. 算子记录事件前最近一次快照 ID。单输入、单并行度、顺序屏障下取下一次连续成功的检查点，要求两次都有已完成的普通检查点记录，并拒绝存在失败检查点的测量。按作业 ID 与检查点 ID 关联 REST 历史中的触发、最后子任务 ACK 和 JobManager 的 `Completed checkpoint` 日志时间。跨容器阶段共用 Docker 虚拟机时钟，毫秒精度，检查点完成至实际读取仍含 Kafka 事务提交、拉取和客户端调度。未单独测得 broker 内部提交时长。
4. 两组均使用 `read_committed`、无自动提交、25 ms 最大拉取等待和相同的主题设置。首条与全日总时间使用驱动的单调时钟。两个分支的尾批并发收取并先打时间戳，再逐日执行 Python 核对。记录每日首个能满足 D+3 的输入发送时间，剩余末三日用结束控制发送时间。不能用 Kafka CreateTime 推算消费延迟。
5. 首批仅在该分支独立新分区的高水位与最后稳定偏移之差达到 5 时，追加组尝试一次检查点 POST，每个分支最多一次。该差值只用于触发，可能包含事务控制记录，不能证明已提交或完整。调用失败时仍等待周期检查点。后续各批无追加，关闭时保留最终检查点、两个输入组位点屏障及 Savepoint。取消 `--visibility` 即恢复原双运行基准。

## 分段及正确性

| 首条分段中位数，ms | 周期 | 追加 |
| --- | ---: | ---: |
| 等待能闭合的后续输入 | 6.32 | 6.54 |
| 后续输入发送至窗口实际发出 | 165.79 | 216.89 |
| 窗口发出至滚动算子开始 | 3.00 | 50.50 |
| 滚动算子 | 9.92 | 10.71 |
| 算子结束至检查点启动 | 4427.50 | 71.00 |
| 启动至最后子任务 ACK | 117.50 | 116.00 |
| 启动至 JobManager 记录完成 | 123.00 | 122.00 |
| JobManager 记录完成至客户端读到 | 7.27 | 7.98 |

最后子任务 ACK 包含在检查点完成阶段内，各行分位数不能相加。作业就绪含首个已完成检查点，中位 2898 / 2220 ms。最终检查点请求到确认 260 / 262 ms，随后输入位点等待 4288 / 4037 ms，Savepoint 停止 508 / 509 ms。各轮停止前均记录 7 个已完成检查点，首末触发跨度约 25 / 15 秒。单位时间检查点密度增加，长期部署须评估额外 I/O 和共享作业相互影响。

在相同历史保留设置下按周期、追加、追加、周期执行四轮，额外执行一次追加组保存恢复。5/5 完整，160 个正常日窗口均实际经 Flink 供给并通过 Python 状态、特征及预警核对，回退 0 日。每轮两个分支分别有 17、13 条预警及各 1 条迟到记录，最终输入位点 19/19 与 20/20。恢复组中点为 10/10、11/11，各保留三个未闭合窗口，续跑没有重放历史。停止后核对四个输出分区均无多余可读结果。恢复组单列，未参与分位数。

资源仅为最终对照期间部分时段的 Docker 快照。JobManager、TaskManager、Kafka 各 12 个有效样本，峰值分别为 1310、1067、784 MiB 和 29%、22%、151% CPU。驱动 11 个有效样本，峰值 206 MiB、1632% CPU，含构造模型的多核运算。采样存在 EOF，未覆盖每轮或独立节点，无法由此推算容量。

## 失败与边界

先导对照的尾批按分支顺序读取，首个分支的模型核对会污染另一条尾批的计时。修正为两边先并发读取后复测。随后有一轮周期组 40 秒首批读取超时，保留全部失败证据。2026-12-17 UTC 的同一独立作业 `323c9c7e6b273f8e818089add464e59c` 和输出主题 `marketlens.resident.09628c5448d94b14958e69199a9ec02b.out` 可按以下顺序复核。

- 08:11:13.908 检查点 1 完成。08:11:14.406 驱动观察到高水位 5、稳定偏移 0。
- 08:11:14.533 Kafka 日志显示分区按 604800000 ms 默认保留期清除首段，最大记录时间戳 1587081599999 来自历史窗口，日志起点推进至 5。检查点 2 到 08:11:18.894 才触发，08:11:19.019 记录完成。
- 独立只读复核得到最早偏移 5、末尾 6，显式定位到 0 后仍无可读业务记录。原设置重试通过，未掩盖失败。另有主题初建 leader 未就绪后自动重试、停止阶段 Kafka 类加载异常和 Flink 指标重名告警，详见日志。

修正仅在探针为新建正常和迟到输出主题设置有限的 `retention.ms`，按当前 UTC 日期距该分支首日的天数加 7 天计算。保留原始历史时间戳和事件时间，不改输入、现存主题或生产配置。两组同日同参数复测。每个独立运行最多发送 4 MiB 正文，限制不覆盖检查点和其他作业。长期生产环境直接沿用超长保留会占用磁盘。应另行验证按业务时间和存储时间分离的主题策略、容量上限及跨保留扫描恢复。不可将本实验直接推广至共享生产分区。

## 复现和证据

在仓库根目录按[滚动历史](replay-rolling.md)打包本地 JAR，确认已有兼容镜像和只读目标资产。只使用新的独立项目。实测 JAR SHA-256 为 `af941740252cb2e1fd42ad64b9b3fa4e0f5b9ca55d33ec038be6f14b2bba1376`。

```powershell
$env:RT_FLINK_IMAGE = 'marketlens-flink:shadow076-d16'
$env:ROLLING_DRIVER_IMAGE = 'marketlens-backend:feed077-d16'
$project = 'ml-txn-' + [guid]::NewGuid().ToString('N').Substring(0, 10)
$files = @('-p', $project, '-f', 'compose.realtime.yaml', '-f', 'compose.rolling.yaml')
docker compose @files up --no-build --pull never -d upload
docker compose @files wait upload
foreach ($mode in @('periodic', 'hint', 'hint', 'periodic')) {
    docker compose @files run --rm --no-deps --pull never --entrypoint python driver -m benchmarks.resident_replay --visibility $mode
}
docker compose @files run --rm --no-deps --pull never --entrypoint python driver -m benchmarks.resident_replay --visibility hint --restore
docker compose @files logs --no-color --timestamps jobmanager | Select-String 'Completed checkpoint|Triggering checkpoint'
docker compose @files stop
```

所有作业已完成保存和读取核对后，只对本次隔离项目执行了 Compose stop。JobManager 容器退出码为 137，TaskManager 和 Kafka 为 143，不能据此宣称容器优雅停机已验证。

本机 Git 忽略目录 `server/data/rolling/` 中，每轮保存 report.json、events.jsonl 与 trace.jsonl。

| 场景 | 证据子目录 |
| --- | --- |
| 周期 1 | txn-8a85c938524242a080f9c6dec1c5cdd4 |
| 追加 1 | txn-19e270473b184799aa91f18c15b8903a |
| 追加 2 | txn-1673103e49104d0bb739ae08b91a043d |
| 周期 2 | txn-8ad409d3ede44194968e85283031cd39 |
| 追加保存恢复 | txn-b1087fc3d5b74c32855f88d0da2c7cfc |
| 原保留期超时 | txn-3417270cc3cb408aa20a2bbd13c10930 |

原始运行日志位于 `server/data/txn-d17/`。最终四轮见 series-3.log 和 analysis.log，恢复见 hint-restore2.log，检查点与资源见 checkpoints.log 和 resources2.log。先导与原保留期记录见 periodic-1.log、series-1.log、series-2.log、periodic-retry.log、hint-restore.log。失败复核见 diagnose1.log、diagnose2.log、timeout-audit.log 和 timeout-explicit.log。Java 首次离线构建在沙箱中无法访问 Maven 插件，后续使用本机已有缓存，24 项测试与打包通过，见 java1.log、java2.log。Python 专项 91 项通过，见 focus3.log。默认、Flink 和实验三套 Compose 静默检查及本次独立项目停止记录见 compose.log、stop.log。
