# 101 独立用户 API 并发专项（v0.7.23，2026-12-21）

## 运行条件

- 工具：`server/benchmarks/independent_user_performance.py`，101 个独立合成账号与 JWT 会话（非服务身份、非正式账号），每账号 5 轮混合读取，10 次预热。
- 目标：本机回环 Uvicorn 单体、合成目录数据、`RATE_LIMIT_MODE=local`、默认 40 线程池；运行前已停止本项目 `5174/18000` 合成预览，固定基准端口 `18000` 无其他占用。
- 输出：`server/data/benchmarks/independent-users-v0723.json`（被 Git 忽略）。该专项只覆盖本机单进程合成读取，不代表正式 Nginx/分布式栈或公网容量。

## 结果

| 模式 | 成功请求 | p50 | p95 | p99 | 吞吐 / 结论 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 每次请求新连接 | 505 / 505 HTTP 200 | 137.40 ms | **413.56 ms** | 519.29 ms | 客户端 p95 <50ms 未通过 |
| 每用户长连接 | 505 / 505 HTTP 200 | 81.99 ms | **188.44 ms** | 325.76 ms | 773.74 请求/s；客户端 p95 <50ms 未通过 |

总计 1,010 个请求全部成功，101 个唯一会话；`target_evaluation.passes_provisional_target=false`。连接复用将 p95 从 413.56 ms 降至 188.44 ms，但距离 API p95 <50ms 参考值仍有明显差距。

## SQLite WAL 优化实验（2026-12-21）

针对阶段诊断中 `workspace_put` 写锁阻塞鉴权查询的问题，在 `AuthStore` 初始化时将身份库设为 `journal_mode=WAL`（默认 `synchronous=FULL` 保持）。`server/benchmarks/p4_api_isolated.py` 101 用户阶段诊断前后：

| 指标（p95） | 改造前 | 改造后 |
| --- | ---: | ---: |
| 新连接整体 | 863.75 ms | 167.86 ms |
| 长连接整体 | 933.42 ms | 462.82 ms |
| workspace_put 新连接 | 1,716.99 ms | 186.43 ms |
| workspace_put 长连接 | 2,020.68 ms | 648.25 ms |
| 新连接 auth 阶段 | 81.50 ms | 14.82 ms |

标准 `independent_user_performance.py` 同一配置复测（`independent-users-wal.json`）：新连接 p95 561.64 ms、长连接 p95 252.51 ms（p50 110.46 ms、620.46 请求/s），1,010 请求全部 200；该只读混合基准受客户端同机线程调度波动影响，仍**未达到 API p95 <50 ms**，不宣称解决目标。WAL 改动保留用于降低读写锁阻塞；后续仍需在正式 Nginx/三业务服务路径拆分客户端连接、鉴权和服务端查询成本。

## 结论与缺口

- 并发用户数 >100 且无错误请求已验证；**API p95 <50ms 仍未达成**，不能把服务端局部路由 p95 或历史缓存命中结果替代客户端并发结论。
- 下一步需在真实 Nginx/三业务服务路径复验，并拆分连接建立、JWT 校验/身份库查询、目录查询与线程池排队成本；本次仅应用 WAL 改善写锁阻塞，未放宽门槛。
- 复现：`PYTHONNOUSERSITE=1 PYTHONUTF8=1 conda run -n fintech python server/benchmarks/independent_user_performance.py --users 101 --rounds 5 --warmup 10 --port 18000 --output server/data/benchmarks/independent-users-v0723.json`（运行前确认端口空闲）。
