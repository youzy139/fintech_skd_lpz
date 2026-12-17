# Flink 回放滚动历史

2026-12-16 本地工作区，基于 54f960b，八处版本声明为 0.7.5，未发布。验证目标是减少日事件中重复携带的原始行情，未改变金融模型或规则。本轮仅验证单运行、单分区回放，5174 未切换。P4 和 P6-06 保持开放。

## 使用与回退

- 配套构建后端和 Flink 作业。使用 docker-compose.yaml 与 compose.flink.yaml，先开启 [核对](replay-feature-shadow.md) 或 [正式供给](replay-feature-feed.md)，再为新会话开启 `FLINK_REPLAY_ROLLING=true`。仅开滚动开关无效。关闭时沿用逐日完整历史模式。不要跨模式或跨作业包恢复保存点。回退时先完成所有活动及待恢复会话，关闭开关后再以原模式创建新会话。
- Python 在每次开始投递时给首日附加最多 60 个既往价格日和收盘价代码。其后只附协议版本和前一事件日，含无收盘价日期。仍逐日发送当日原始观测，保持原消息大小限制。没有预计算结果。
- 单运行作业先过滤会话及运行，再沿用日窗口、原水位线、去重和迟到分流。窗口后按运行分组，托管状态保存会话、运行、上次事件日期、代码及至多 60 个价格日。无收盘价的日期只推进事件日期。追加当日后复用原六列算法，输出后裁掉最早一行。相关性等指标仍逐窗重算。
- 前序日期断开、输入缺失或日期倒退时，当前窗口没有可选特征，既有状态不被覆盖。后续不能接上时继续由 Python 计算，直到收到可用的更新前缀。状态存储读写失败会传递给 Flink。原 5000ms 周期、事务读取、最终检查点、输入位点屏障和 Savepoint 停止逻辑保留。

## 数据通道实测

Windows Docker Desktop，Kafka 4.3.2、Flink 2.2.1，本地 Java 21 以 release 17 打包。复用已有镜像和本地 JAR。只读加载目标资产目录中的 39 个资产，2020-03-01 至 05-15 的 76 个日期。两组均启用 Flink 供给与 Python 对照。每轮独立主题和作业，按原版、滚动、滚动、原版顺序执行。每列为实测值，时间单位毫秒。

| 模式 | 日消息正文总字节 | 编码累计 | 生产累计 | 作业就绪 | 首条已提交结果 | 最后一日确认 | 收尾 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 原版 1 | 2,434,891 | 36.33 | 675.03 | 3992 | 6927 | 9866 | 6588 |
| 滚动 1 | 200,152 | 5.32 | 531.52 | 3616 | 5313 | 8463 | 6325 |
| 滚动 2 | 200,152 | 5.35 | 524.64 | 3026 | 4710 | 7750 | 6574 |
| 原版 2 | 2,434,891 | 39.91 | 619.45 | 1485 | 3273 | 6243 | 6570 |

消息正文按发送前序列化值累计，不含键、Kafka 协议和结束控制事件。首条和最后确认从调用管线 start 前计时，已完成 Python 引擎初始化。生产累计含行情读取、编码和发送确认。首轮遇到 Kafka 协调器暂不可用告警，自动恢复，消费端启动 1041ms，其余约 9ms。未剔除首轮。消息正文减少 91.78%，编码均值约 38.12 → 5.34ms，生产累计均值约 647.24 → 528.08ms。整段时延波动大，各模式仅两轮，不估计尾分位。未覆盖 Nginx、结果持久化和 WebSocket 可见，不能推断端到端达标。

对照四轮与第 13 日暂停再投递的一轮，均为连续 76 日、104 条预警、两版模型，所有日均使用 Flink，去除 replay_time 后按 results_close 的相对及绝对容差 1e-12 逐日一致。另一次仅通过保存点恢复时，前 38 日不发送结束控制，确认 35 日后保留三个未闭合窗口。恢复后只发后续 38 日及结束控制，不重发历史，获得 41 日结果。两段分别等待最终检查点与位点提交后保存，合计 76 日逐日通过 Python 对照、104 条预警。输入组最终 77/77，LAG 0。该专项不等同于跨版本升级或完整故障矩阵。

## 复现及证据

在本地已有兼容镜像和打包后的 flink/target/marketlens-flink.jar 时，使用全新隔离项目。独立驱动每个作业最多发送 16 MiB 的日消息正文，此上限不覆盖检查点、其他主题或镜像。新编排将 Kafka 日志显式放在专用卷。实测使用同等本地覆盖文件，仓库版另将纯模型和示例配置只读挂载，并将输出改为 server/data/rolling。仓库版已核对 Compose 配置。

```powershell
$env:RT_FLINK_IMAGE = 'marketlens-flink:shadow076-d16'
$env:ROLLING_DRIVER_IMAGE = 'marketlens-backend:feed077-d16'
$project = 'ml-rolling-' + [guid]::NewGuid().ToString('N').Substring(0, 10)
$files = @('-p', $project, '-f', 'compose.realtime.yaml', '-f', 'compose.rolling.yaml')
docker compose @files up --no-build --pull never -d upload
docker compose @files wait upload
docker compose @files run --rm --no-deps --pull never driver
docker compose @files run --rm --no-deps --pull never driver --state-only
docker compose @files stop
```

本次证据位于忽略的 server/data/rolling-d16，主对照 f272ab9a5e4849ed8ab5b587d4126d19/jobs.jsonl，单独恢复 f568876587b9478793b237b2022faecf/jobs.jsonl，另见 driver.log、restore.log、final-offset.log、focus.log、full.log、java.log、stop.log。专项 91 通过，后端 452 通过、1 跳过、覆盖率 81.83%，Java 21 项通过。仅新增后台配置、作业与基准，未改前端或公共接口。本次未重跑浏览器、持续吞吐或远端 CI。

下一步建议先在隔离基准中验证常驻作业的运行间隔离。不同回放日期会共享算子水位线，单独按运行分组无法独立推进事件时间。必须先验证晚启动的早期历史、跨运行空闲、乱序迟到、独立恢复与事务提交，避免直接替换现有日窗口。
