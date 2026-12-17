# 双运行常驻作业隔离实验

2026-12-17，基于 v0.7.8 的未发布工作区。仅在独立的 Kafka 4.3.2 和 Flink 2.2.1 项目上运行。目标是验证较晚初始化的早年行情能否复用同一 Flink 作业，并量化省去作业启动后仍存在的等待。

## 实验范围

原任务接收显式的 `--benchmarkSecondRun` 时才增加第二条固定分支。仅允许 rt-resident-v1 与两个不同的随机运行 ID，主题、输入消费组、事务前缀及状态独立。两个分支分别从 Kafka 读取，先过滤当前运行，再分配时间戳和水位线。沿用两天乱序、一天滚动窗口、两天允许迟到、迟到分流、去重、六列滚动价格历史、5000ms 检查点与事务输出。原分支算子 UID 保持不变。

每次作业停止前发起最终检查点、等待两个输入组位点，再用 Savepoint 停止。作业及保存点由两条分支共享。实验没有动态注册任意会话，也没有验证单独停止、释放或恢复其中一条分支。第二条分支在提交作业时预先创建。生产回放没有接入此模式。

## 实验过程

- 加载真实目标资产，分别使用 2020 和 2018 年 4 月 12 至 27 日。较晚年份先产生 5 个已提交结果，随后向早年主题投递一条其他运行的未来结束控制，再开始早年回放。若两边共享水位线或在运行过滤前推进水位线，早年事件可能被误判为迟到。
- 各运行先发送 8 日，交换第 3、4 日并重复第 5 日。在看到 5 个正常窗口后再发送第 1 日，要求每个分支的迟到主题均收到且仅收到该记录。最后以相反顺序发送剩余日期和各自的结束信号。恢复组在中点保存，重新提交同一拓扑恢复两侧各 3 个未闭合窗口。Python 进程保持运行。
- 按预期日期逐日核对会话、运行、事件、窗口范围、原始观测和资产数。经过 read_committed 读取的六列必须实际供给模型并通过 Python 状态和预警核对。作业停止后分别检查正常及迟到主题均无多余可读消息。

## 结果与限制

| 场景 | 作业就绪 ms | 2020 首条 ms | 2018 首条 ms | 正常输出 | 迟到输出 | 最终提交/目标 |
| --- | ---: | ---: | ---: | --- | --- | --- |
| 不停作业 | 5311 | 4854 | 4532 | 16 + 16 | 1 + 1 | 19/19、20/20 |
| 中点保存恢复 | 4294，恢复 2792 | 4859 | 4590 | 16 + 16 | 1 + 1 | 19/19、20/20 |

首条计时从各分支发送首日之前至取得首个已提交正常窗口，包含窗口闭合和事务可读等待。输入已在内存中构造，计时不含作业启动、Python 推断、落库及浏览器可见。两次各 32 日通过逐日核对，0 日 Python 回退，各产生 17 + 13 条预警。恢复组中点输入位点 10/10、11/11。连续组最终检查点 259ms、两个组位点等待 4298ms、保存停止 512ms。每场景仅一轮，无法估算稳定的 p95。P4 仍未关闭。

第一次核对迟到消息时错误地使用了正常窗口的排序结果。迟到侧输出保留原观测顺序，已改为严格核对实际发送的原始事件。首次失败及两轮成功均保留。创建新主题时出现 Kafka 分区领导者暂不可用的告警，客户端自动恢复。

建议保留为独立基准。下一步把水位线闭合、检查点开始与完成、事务可见三个时间点分开采样。两条分支共享一次检查点和重启范围，直接推广到多用户环境会带来相互等待、资源增长和恢复耦合风险。暂不接入 5174。

## 复现

在仓库根目录使用与[滚动历史](replay-rolling.md)相同的环境、可用镜像与本地打包方法。使用新的项目名，无宿主端口。每运行限制 4 MiB 消息正文，此上限不包含检查点、镜像或其他运行。

```powershell
$env:RT_FLINK_IMAGE = 'marketlens-flink:shadow076-d16'
$env:ROLLING_DRIVER_IMAGE = 'marketlens-backend:feed077-d16'
$project = 'ml-resident-' + [guid]::NewGuid().ToString('N').Substring(0, 10)
$files = @('-p', $project, '-f', 'compose.realtime.yaml', '-f', 'compose.rolling.yaml')
docker compose @files up --no-build --pull never -d upload
docker compose @files wait upload
docker compose @files run --rm --no-deps --pull never --entrypoint python driver -m benchmarks.resident_replay
docker compose @files run --rm --no-deps --pull never --entrypoint python driver -m benchmarks.resident_replay --restore
docker compose @files stop
```

本地忽略目录 server/data/rolling 下的 resident-3fba09295d834fe2802b7969e128dc45 为首次失败，resident-9b5e15bf1a5f4b088c2c3698dd86f415 为连续组，resident-a4afac813b1644e6a9e04d82ed01ce19 为恢复组。各含 report.json 和 events.jsonl。server/data/resident-d17 保存运行日志、专项 95 项、完整后端 456 项通过与 1 项跳过（覆盖率 81.83%）、Java 22 项和打包记录。默认、Flink 和独立验证编排配置检查通过。没有本轮新代码的前端、浏览器或远端 CI 测试。
