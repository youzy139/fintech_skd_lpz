# 回放精确动量裁剪与 Flink 检查点延迟优化

日期：2026-12-10。本轮承接真实数据完整 Compose 三通道基线，针对当日特征重复计算和 Flink 检查点等待进行优化。本文记录的是**尚未初步验收、尚未升版、尚未提交或推送的开发中批次**，版本声明保持 `0.6.23`，不移动任何标签。

> 归档说明（2026-12-15）：本文保留 2026-12-10 当时的测量口径、限制和未提交状态，不改写原始结论。精确动量裁剪已由 `v0.6.30` 收口；Flink 检查点调参已按“停止压缩检查点周期”的决定全部排除，历史延迟数字不归因于当前代码，也不替代当前候选复验。

## 1. 基线与瓶颈

优化前后均使用 Compose 项目 `marketlens-clean-20261206d` 的真实数据卷，经 Nginx `http://127.0.0.1:5173` 访问；不是空卷导入。数据为 1,046 个文件、1,556,492 条逻辑记录、0 个错误、39 个有效资产和 3,340 个状态日。事件日为 `2026-04-30`，每轮 39 条输入，三通道各 20 个独立单日会话，严格目标为端到端 p95 `<100ms`。

真实画像显示，开始日前有 314,279 条历史行情、3,843 个有效特征日和 3,339 个预热状态。测量日恰好触发 walk-forward 重训，cProfile 中 KMeans 是当日推进的主要耗时，不能跳过拟合、减少 `n_init` 或改用可能改变结果的近似算法。

Flink 基线管道启动 p50/p95 为 3,350.670/6,325.901ms，输入阶段为 3,609.903/4,909.311ms。作业在输入前等待首个检查点，窗口结果经 Kafka Exactly-once 事务输出，`read_committed` 客户端还需等待检查点提交。不得通过关闭首个检查点、事务或必要窗口消除这些等待。

## 2. 实现与精确结果契约

### 2.1 只裁剪严格等价的动量输入

修改 `market_core/models/features.py`：指定 `output_start` 时，按最大滚动窗口保留计算所需的历史后缀，用于逐资产动量和相关性计算，避免处理与输出无关的更早逐资产动量行。

初次实现同时截断市场收益和趋势输入后，精确测试发现 pandas 滚动标准差、滚动均值可能出现约 `1e-16` 的 ULP 差异，并改变回放状态字典。该实现已撤回，**没有放宽断言或接受近似结果**。最终版本仍在完整索引上计算 `market_return`、`volatility`、`trend` 和 `sample_count`，只裁剪已证明逐位等价的动量及相关性输入。

`server/tests/test_models.py` 新增不规则资产日期、缺失观测和连续 15 个输出日的逐位对照；既有单输出日精确测试和完整 walk-forward 回放对照继续通过。

### 2.2 缩短检查点等待但保留容错

- `checkpoint_interval_ms` 从 5,000 调整为 1,000；新增 `checkpoint_min_pause_ms=100`，贯通核心配置、本地示例、Compose 配置、Python 作业参数和 Java `DailyWindowJob`。
- 保留输入前首个检查点、1 日事件时间窗口、既有水位线、去重、迟到分流、Kafka Exactly-once、`read_committed`、Savepoint 和恢复路径。
- 更短周期会增加检查点频率，不把延迟改善外推为持续吞吐或资源效率改善；资源峰值单列。

业务 API、前端结构、金融模型参数、预警规则和结果结构不变。环境证据为 `server/data/benchmarks/compose-optimized-environment.json`：代码 HEAD 为 `44460a18f2fcf2da4f49be51aebd51d4d42ea28b`，测量时 tracked diff SHA-256 为 `5d1d8f1a89ebccb0c2b14bb20dbde44d118c9d57133d5aa23c7072affa083373`，后端镜像为 `sha256:6ea97fd153da19b77717a374548dab967bc90c6ef1a68c83df51fb950f591595`，Flink 镜像为 `sha256:3499e90bf4b11346817153e3a45885b89cf9c5f91dbd73465962268a7b2a3f53`。

## 3. 自动化回归

- 特征、回放和 Flink 专项：26 项通过。
- 完整后端：**343 项通过、1 项跳过，分支统计总体覆盖率 81.30%**，高于 30% 门槛；保留既有 FastAPI TestClient 的 StarletteDeprecationWarning。
- 本机使用 IntelliJ IDEA 2026.1.1 随附 Maven 和 JBR 执行 `mvn -B -ntp clean test`：6 个 Java 源文件和 2 个测试源文件强制重编译，**6 项测试通过**。
- 当前代码 Docker 镜像重新构建，镜像内 Maven 同样 **6 项测试通过**。
- `scripts/check_versions.py`：8 处版本声明均为 `0.6.23`。

本机最初 `mvn` 命令失败只是 Git Bash `PATH` 未包含 Maven，不能据此表述为未安装；随后已定位实际安装路径并完成本机强制重编译。

## 4. 优化前后同口径结果

两轮均使用未修改的 `server/benchmarks/replay_e2e_latency.py`，SHA-256 为 `51e24b33d2bd50f1149b5b4abd0594321048ca7d3ab22c90b18259f9c066e5ec`。每组三通道均为 20/20 完整、20/20 推送与持久化结果一致。

| 通道 | 优化前 p50 / p95 | 优化后 p50 / p95 | p50 降幅 | p95 降幅 | 严格目标 |
| --- | ---: | ---: | ---: | ---: | --- |
| local | 171 / 266ms | 156 / 234ms | 8.772% | 12.030% | 未通过 |
| Kafka | 188 / 344ms | 172 / 344ms | 8.511% | 0.000% | 未通过 |
| Flink | 8,203 / 10,125ms | 4,281 / 4,640ms | 47.812% | 54.173% | 未通过 |

local 当日模型处理 p50/p95 从 79.461/100.692ms 降为 75.669/84.881ms；引擎初始化 p95 从 139.586ms 升至 144.372ms，不能宣称所有分项改善。Kafka 端到端 p95 没有下降，当日模型处理 p95 从 87.714ms 升至 93.723ms，不能只报告 p50 改善。

Flink 主要分项如下：

| 分项 | 优化前 p50 / p95 | 优化后 p50 / p95 | p95 变化 |
| --- | ---: | ---: | ---: |
| 管道启动 | 3,350.670 / 6,325.901ms | 3,264.692 / 3,367.386ms | 降低 46.768% |
| 输入／窗口等待 | 3,609.903 / 4,909.311ms | 823.197 / 1,197.697ms | 降低 75.604% |
| 当日模型处理 | 82.239 / 93.873ms | 74.347 / 97.882ms | 上升 4.271% |
| 引擎初始化 | 41.789 / 46.366ms | 40.200 / 234.930ms | 上升，保留离群值 |

首轮冷端到端 local 从 5,812ms 降为 5,641ms，Kafka 从 1,453ms 降为 1,437ms，Flink 从 8,188ms 降为 4,984ms。每种通道每批只有一个 cold 样本，不能据此宣称冷启动分布改善或达标。

## 5. 结果审计与资源代价

- 优化后按 20 个序号比较 local/Kafka/Flink，三通道结果全部一致。
- 再按通道和序号读取优化前后共 60 组新旧会话，全部满足 `results_close(..., tolerance=1e-12)`。
- 两层审计均重新读取持久化结果，不只比较推送摘要或结果 SHA-256。

优化后资源快照为 local 20 次、Kafka 19 次、Flink 31 次，共 70 次，采样错误均为 0。Flink 测量期间，JobManager CPU 瞬时峰值从基线 101.55% 升至 207.68%，TaskManager 从 72.50% 升至 84.61%；TaskManager 内存峰值从 991.4MiB 升至 1,106.944MiB，JobManager 内存峰值从 1,375.232MiB 降为 1,277.952MiB。不同批次瞬时峰值受运行时长和采样时点影响，不能单独推断平均利用率；更频繁的检查点存在明确资源代价。

## 6. 原始证据与结论

原始证据位于 Git 忽略目录：

- `server/data/benchmarks/replay-real-advance-profile-before.txt`：真实历史推进画像和 KMeans 重训证据。
- `server/data/benchmarks/compose-optimized-environment.json`：当前代码、镜像、检查点参数和数据预检。
- `server/data/benchmarks/replay-e2e-latency-compose-optimized-{local,kafka,flink}-final.json` 及对应 `-runner.json`：优化后 20 轮和逐次资源快照。
- `server/data/benchmarks/compose-optimized-p402-comparison.json`：优化后三通道冷/热、分项、结果和资源对照。
- `server/data/benchmarks/compose-optimization-before-after.json`：优化前后指标、60 组新旧结果及资源对照。
- 优化前基线仍保留在 `compose-real-p402-comparison.json` 及对应 `compose-real-*-final` 报告中，没有覆盖。

**P4-02 保持未勾选。** 本轮在保持结果一致和容错契约的前提下降低了延迟，尤其缩短了 Flink 输入／窗口等待，但三通道严格 `<100ms` 仍全部未通过。Flink 管道启动 p50 仍有 3,264.692ms，local 仍有引擎准备、深拷贝和真实重训成本。

下一步应进一步分解 Flink 作业调度与首检查点耗时，并评估不破坏会话隔离和恢复语义的作业生命周期优化；local 则应剖析重训和会话副本成本。不得通过减少模型拟合、跳过检查点、关闭 Exactly-once 或继续无依据压缩检查点周期制造达标数字。本轮仍是单节点、真实数据、单日冒烟，不是持续负载、多节点、高可用、正式容量、生产 SLA 或金融效果验收。
