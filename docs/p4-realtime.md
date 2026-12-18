# 独立实时基准与结果订阅

[每运行独立事件循环实验](p4-lane-isolation.md)用相同输入比较 2、4、8 路的共享和独立进程。可选 `--isolation process` 要求流式取证、独立审计、Journal 专属线程和常驻模型进程。

最新[独立审计与容量测试](p4-audit-capacity.md)可用 `--storage stream --audit process` 隔离逐条复核。新建持续运行可用 `--prime` 在首批前读回已确认的 Kafka 种子。两项默认均不开启。

后续[输入与提交实验](p4-ingress-pipeline.md)提供 `--kafka-batch`、`--stagger`、`--merge-rows`、`--merge-ms` 和 `--storage stream`。默认保留逐条回执、同时起步、单批提交与内存样本。

[常驻模型与多运行实验](p4-model-workers.md)新增可选的 `--model pipe|shm` 与 `--runs 2|4|8`。不指定时保留双运行和线程模型。恢复探针使用单运行，不能同时指定 `--runs`。

后续[独立 Journal 线程与阶梯压测](p4-journal-ladder.md)复用下文的实验项目创建流程。追加 `--journal worker` 可将每运行的存储操作移出事件循环，默认 `inline` 保持原对照口径。以下数字为 v0.7.12 当时的测量。

## 测量对象

实时实验保留独立的逐条预览和事务确认两条输出。正式历史回放仍使用原有 local、Kafka、Flink 三通道。此处的单日封口不取代正式事件时间 1d 窗口。P4-02 仍按正式 Nginx 的 start 请求发出至收到 replay_day 计时，P4-03 要求持续超过每秒 10 万条。两项都保持开放。

```mermaid
flowchart LR
    D["只读历史与日线"] --> C["每运行独立的历史、滚动统计与拟合器"]
    D --> T["真实收盘价 + 模拟修订与事件时钟"]
    T --> N["Nginx 输入 WS"]
    N --> K["Kafka 按资产分七区"]
    K --> F["Flink 双并行源 → 有序汇合 → 增量六列"]
    K --> B["核对原始字节与位点 → 自适应模型"]
    C --> B
    C --> F
    F --> P["预览主题"]
    F --> X["事务主题 read_committed"]
    P --> J["逐条核对六列与来源 → Journal FULL"]
    B --> J
    J --> W["Nginx HTTP / WS 可补读 PREVIEW"]
    J --> A["封口、全分区位点、保存点、尾部及标量审计"]
    X --> A
    A --> S["单日 FINAL"]
```

每运行有独立主题、消费组、作业、SQLite 文件和租约。运行之间并行。运行内按资产的 Kafka key 分区，验证真实分区、原始 offset、序号、修订与日期。每区第一条为一致的 seed，空分区也要提交封口凭据。全局序号连续才可更新六列，重排跨度上限 8192。水位线保留两天乱序和 30 秒空闲检测，独立日终由全分区封口决定。Flink 托管状态保存原始输入，恢复时重建统计，单日上限 100 万条或 256 MiB。单运行仍有一个有序汇合算子。

源消息由幂等生产者按 acks=all 确认。Python 与 Flink 并行计算，核对 Flink 六列后才允许写入。私有拟合器只复用相同训练历史，逐条试算只使用已经到达的修订。队列短时直接计算，突发时最多合并八条连续且已就绪的输入，默认额外等待 0 ms。可选等待从首条入队开始消耗，实际调度可能超时，保留单条路径。独立的 2232 个快照对照中，31 条突发时普通日和重训日的模型试算 p95 分别从 102.67、112.43 降到 55.62、62.07 ms。该项为 Windows 单线程模型实验，从入队到计算就绪，未含传输。批量标准化和历史复用保持不变，PCA 投影和置信度按单行域模型的运算顺序计算。

## 发布边界

- [结果服务](../server/benchmarks/preview_result_service.py)在隔离驱动进程内提供独立的只读 FastAPI 应用，不接入正式用户或身份库，不发布宿主端口。写入方持 15 秒租约，每 4 秒续租。持久化任期和持有者在 SQLite 写事务内复核，事实、进度和校验链一起提交。重复写入须内容一致。接管先校验前缀。
- 通过 `GET /results/{run}?kind=PREVIEW&after=0&limit=64` 分页，或 `/ws/{run}?kind=PREVIEW&after=0` 订阅。运行 ID 为 32 位小写十六进制。按运行和类别分别保存最后处理成功的 seq，断线后作为 after 补读。HTTP 每页 1 至 100 条。只读服务与输入适配器分离，隔离网关的 `/ingest/{run}` 仅接收一次预先声明的输入序列。
- PREVIEW 为已经落盘的时点试算，后续修订会改变当前快照。可信驱动核对事务副本、各区封口、最终 Checkpoint、全部输入位点、Savepoint、停机尾部、页面读回和逐条标量结果后才允许封存。FINAL 流只含最后一份快照，seq 为 1，source_seq 指向最后一条 PREVIEW。服务校验总数和内容摘要，外部屏障由驱动负责。该协议尚不提供跨主机的独立验证或生产授权。
- 时延由同一个客户端单调时钟，从输入 WS 发送前至结果 WS 收到后测量，两个方向都验证 Nginx 专用响应头。预热、作业启动及首个检查点在流量前，收尾与最终审计另列。单运行在途上限 128，另记计划发送偏差、积压及最老等待时间。通过时间条件控制输入速率，完成以实际消息、游标及屏障判断。各阶段存在重叠，不能将分位数相加。

## 同代码复测

2026-12-18，Windows 11、Docker Desktop 24 vCPU 和约 15.34 GiB 内存，Kafka 4.3.2、Flink 2.2.1、Nginx unprivileged 1.27.4、Python 3.12.10、aiokafka 0.12.0、FastAPI 0.115.12、websockets 16.1.1。复用 marketlens-flink:shadow076-d16 与 marketlens-backend:review2-d17，使用工作区源码和 v0.7.12 新打包作业，JAR SHA-256 为 `6bee91fc7f97639b0b30134560d094034a1205f198b8d16a5c3f4e257c1bb0a5`。基准父提交 1f5b795，实验在提交前运行。

普通日 2020-04-15 与重训日 04-16 各一个独立运行，每日 31 只真实日线资产。按 250 ms 间隔各发 8 条，反转相邻模拟事件时间，最后一次修订还原真实收盘价。两运行重叠约 61.25 秒，合计 3936 条。这是限速的模拟逐条输入，不能推断真实逐笔流量或最大吞吐。每组依次启动新作业，共用已运行的独立基础设施，包含首批模型计算。每种配置在最终代码上各跑一次。

| 输入至 PREVIEW 可见 | p50 ms | p95 ms | p99 ms | 最大 ms | <100 ms 条数 | 每运行最大积压 | 含排空条/秒 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| ordered + 100 ms | 391.78 | 586.98 | 624.14 | 636.57 | 2 | 23 | 63.83 |
| drain + 100 ms | 82.04 | 125.88 | 137.45 | 186.10 | 2639 | 8 | 64.13 |
| drain + 5 ms | 61.96 | 101.08 | 140.25 | 211.63 | 3729 | 8 | 64.15 |

每组发送、WS 收到和核验均为 3936，错误率 0，末端业务积压和七分区最终输入 LAG 均为 0。逐日输入及业务摘要相同，核对范围包含每条六列、状态与预警。两端配置的最大采样等待从 609.23 降至 124.20 ms，按 250 ms 采样，不能替代逐条最大时延。优化组有 207 条耗时至少 100 ms。按此负载处理速率约为每秒 10 万条的 0.064%，没有尝试以加速输入或重复计数来外推上限。

| 诊断阶段 p95（ms） | ordered + 100 | drain + 100 | drain + 5 |
| --- | ---: | ---: | ---: |
| 发送至 Kafka 确认 | 9.67 | 31.60 | 64.92 |
| 发送至输入回读 | 570.80 | 40.65 | 76.68 |
| 发送至 Flink 预览到达 | 178.49 | 114.63 | 82.26 |
| Flink 六列算子内部 | 0.024 | 0.027 | 0.028 |
| 模型排队 | 0.37 | 19.45 | 21.00 |
| 模型推断 | 14.64 | 29.99 | 27.07 |
| Journal 提交 | 6.06 | 8.24 | 10.01 |
| 持久化至 WS 收到 | 2.26 | 10.27 | 16.91 |
| 发送至 Kafka 事务副本可读 | 4894.50 | 4797.13 | 4852.44 |

原来逐分区 getone 等待指定记录时，同一 broker 上其他未消费分区会影响预取，aiokafka 的预取退避为 100 ms。改为 getmany 一次读取所有就绪分区，每次最多 128 条，每区有界缓冲 160 条，仍按顺序验证每条字节和位点。第二步只将这个独立作业的算子间缓冲超时从 100 降至 5 ms，检查点周期仍为 5000 ms。相对原始对照，端到端 p95 降低 82.8%。相比只改读取，5 ms 缓冲下的 p99 从 137.45 升至 140.25 ms，Kafka 平均 CPU 从 15.94% 升至 32.93%。相比原始对照，模型排队、Journal 和 WS 局部耗时上升。下一次应先验证驱动内同步写入对事件循环和输入确认的影响。

优化组作业从提交至运行并完成首个检查点用时 2.01、3.26 秒。最终 Checkpoint 约 0.26 秒，随后等待消费组位点约 4.79、4.82 秒，保存点停止约 0.51、0.52 秒。封口至 FINAL 为 25.56、26.13 秒，对照为 24.35、24.96 秒。优化组这一段含 HTTP 回读和约 13.89、14.15 秒标量复核。FINAL 自首条输入起历时 89.21、90.99 秒，包含整个限速输入期。正式提交的延迟仍未解决。

资源采样覆盖驱动启动至审计结束。每格为 Docker CPU 平均百分比 / 峰值百分比 / 峰值内存 MiB，100% 对应一个逻辑核。两端各 33 个采样，采样错误 0。

| 组件 | ordered + 100 | drain + 5 |
| --- | ---: | ---: |
| 驱动与结果 API | 33.00 / 125.81 / 276 | 41.45 / 115.57 / 304 |
| Kafka | 15.18 / 129.10 / 1085 | 32.93 / 143.83 / 1102 |
| TaskManager | 7.34 / 63.29 / 1153 | 11.80 / 46.00 / 1174 |
| JobManager | 4.47 / 81.76 / 1471 | 1.31 / 5.06 / 1482 |
| Nginx | 0.45 / 1.90 / 23 | 0.17 / 0.63 / 23 |

## 恢复与原始记录

恢复组单独重放 04-16，先写入 15 条，精确重投一条，完成最终检查点、输入位点和 Savepoint 后停止。重开 Journal，取得新任期，核对已有前缀，提交保存点重启作业。Flink 报告 restored=1，继续 16 条。其中分区 2 无报价，仍核对起点和封口。另向已经封口的分区注入一条迟到修订，先确认该段位点，再封其余分区。共计 31 条有效、1 条重复、1 条封口后迟到，最终逐条核验一致。第二阶段开始至就绪 3080.60 ms，首条可见 3129.40 ms。此处保留驱动进程、模型与 Kafka 客户端，验证范围限于作业重启与持久化前缀恢复。正式 1d 窗口的迟到判定和整机失效不在该组内。

本机证据根目录为 `server/data/rt4-d18/`，受 Git 忽略。最终版复测的汇总见 final-comparison.json，资源见 statsD.jsonl。工作区对照父提交、JAR、驱动代码与输入摘要记录在各份报告中。

| 日志 | results 子目录，每个目录含 report.json |
| --- | --- |
| baseline3.log | 64fc9bfddc2b49c7afb3dd6f972dd924 |
| drain4.log | 4bf503cd2c4b4c7c93352c2d222f9aab |
| fast3.log | 2c182f78c61140f092be692473eb2d54 |
| recover5.log | 1f7fff84dd894c989cf39101315e0b99 |

其他尝试与限制如下。

- nginx-first.log 保留首次正则配置启动失败，java1 保留首次编译失败。recover1.log 记录 Uvicorn 版本不支持所选 WebSocket 协议，recover2.log 记录新消费组协调器未就绪。改用兼容协议，协调器仅在原 60 秒位点屏障内有限重试。新主题建立期间的元数据重试同样留在各轮日志。
- drain1.log 中 3936 条已可见，但空分区起始记录未核销，尾部检查失败。改为退出并行预取前核对全部输入分区。此前探索组 baseline1 / drain2 / fast1 的 p95 为 587.95 / 129.09 / 89.33 ms，首组驱动版本有差异。
- baseline2 与 fast2 的标量容差检查通过，但 checkpair1.log 中 263 条置信度末位有差异，最大约 4.44 × 10⁻¹⁶，可能导致按字节去重冲突。exact-before.log 记录精确断言复现，exact-after.log 为修复后复测。上述结果均未混入最终表。模型专项数据位于 adaptive-final，早期探索在 adaptive-compare-7b6ed58f。

## 复现与回退

在仓库根目录准备本地镜像和单独打包的当前 JAR。要求 Compose 支持 `!override`，本次复用了 Flink 2.2.1 和与 requirements.txt 兼容的后端镜像，当前 Python 源码只读挂载。每次整套实验用新的项目名和输出目录。以下 Bash 示例假设本机已有对应镜像和 Maven。切勿对已有卷执行初始化。

```bash
set -eu
id=$(python -c 'import uuid; print(uuid.uuid4().hex[:12])')
project="ml-rt4-$id"
out="./server/data/$project"
mkdir -p ./server/data
mkdir "$out"
mkdir "$out/results" "$out/java"
cp -R flink/src flink/pom.xml "$out/java/"
mvn -f "$out/java/pom.xml" package > "$out/maven.log" 2>&1
export PREVIEW_JAR="$out/java/target/marketlens-flink.jar"
export PREVIEW_RESULTS="$out/results"
export RT_FLINK_IMAGE=marketlens-flink:0.7.12
export PREVIEW_DRIVER_IMAGE=marketlens-backend:0.7.12
export MARKETLENS_GIT_REVISION=$(git rev-parse HEAD)
touch "$out/empty.env"
dc=(docker compose --env-file "$out/empty.env" -p "$project" -f compose.realtime.yaml
    -f compose.preview.yaml -f compose.preview-commit.yaml -f compose.p4.yaml --profile benchmark)
"${dc[@]}" config -q
"${dc[@]}" up -d --wait --pull never kafka jobmanager taskmanager gateway
"${dc[@]}" run --no-deps --pull never --user 0 --entrypoint sh driver -ec \
    'test -z "$(ls -A /journal)" && test -z "$(ls -A /results)" && chown 10001:10001 /journal /results'
"${dc[@]}" run --no-deps --pull never upload > "$out/upload.log" 2>&1
python server/benchmarks/p4_resources.py --project "$project" --output "$out/stats.jsonl" --seconds 510 &
sampler=$!
measure() {
    label=$1
    shift
    "${dc[@]}" run --no-deps --pull never --use-aliases driver "$@" > "$out/$label.log" 2>&1
}
measure baseline --fetch ordered --buffer-ms 100
measure optimized --fetch drain --buffer-ms 5
measure fetchonly --fetch drain --buffer-ms 100
measure restore --restore --fetch drain --buffer-ms 5
wait "$sampler"
"${dc[@]}" logs --no-color gateway jobmanager taskmanager kafka > "$out/stack.log" 2>&1
"${dc[@]}" stop gateway taskmanager jobmanager kafka
```

同一项目只允许一个驱动占用 driver 别名。每轮在日志中查找 `/results/<id>`，其对应子目录含 report.json 与各运行积压轨迹。用 `python server/benchmarks/p4_resources.py --summary <stats.jsonl> --start <started> --end <finished>` 按报告 UTC 区间汇总，若采样未覆盖全程需另开新文件重测。失败保留日志和卷，先确认作业已结束，再停止独立项目。回退只需停止该实验，原正式环境始终使用原路径。
