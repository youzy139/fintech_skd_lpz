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

## 连接复用、工区写队列、读缓存与正式多服务路径（2026-12-22）

- `AuthStore` 改为线程本地 SQLite 连接复用；`save_research_workspace` 进入单写线程批量事务队列（最多 128 个工区更新合并一次提交，调用方仍等待 durable commit）；`MarketService` 缓存资产列表，远程目录读取增加 `VersionedCatalogReader`（按 `data_version` 键控、TTL 1 秒、单飞加载、版本变化清缓存）；默认 Compose 增加 `SERVER_THREAD_POOL_SIZE` 透传，默认仍 40。
- 本地 101 用户阶段诊断（`p4_api_isolated.py`，连接复用/写队列后）：新连接 p95 134.96 ms、长连接 p95 318.19 ms（p50 47.57 ms）；较 WAL 单改动的 167.86/462.82 ms 进一步下降，但仍高于 50 ms。
- 正式路径基准 `server/benchmarks/formal_api_performance.py` 在隔离项目 `ml-compose-0723` 的容器网络内运行，目标为真实 `Nginx(frontend:8080) → backend → feature/data-service`，101 个合成账号、1,010 请求全部 HTTP 200：

| 客户端/服务线程池 | 新连接 p95 | 长连接 p95 | 长连接 p50 | 备注 |
| --- | ---: | ---: | ---: | --- |
| 单进程客户端 / 40 | 2,538.68 ms | 205.75 ms | 147.30 ms | 客户端 101 线程受 GIL 调度影响明显 |
| 8 进程客户端 / 40 | **393.49 ms** | **240.54 ms** | 148.14 ms | 608.01 请求/s；正式路径基线 |
| 8 进程客户端 / 96 | 417.49 ms | 214.91 ms | 146.66 ms | 96 线程无稳定收益 |

- 正式路径 p95 仍未达到 50 ms；机器可读报告：`server/data/benchmarks/formal-api-v0726.json`、`formal-api-t40-p8.json`、`formal-api-t96-p8.json`。结果仍然受同机 Docker/客户端调度、多层代理与重复鉴权影响，未描述为生产 SLA。

## 正式路径逐跳 span 与执行器/连接池（2026-12-22）

- 每个服务响应增加 `X-MarketLens-Timing`（JSON span 列表，含 service、total_ms、auth_ms、governance_ms、handler_ms），代理转发并合并上游 span；Nginx 配置增加 `X-Nginx-Timing`（request/upstream/connect/header 秒值，需重建前端镜像生效）。
- 服务间 `feature_proxy`、`alert_proxy`、`RemoteCatalogClient`、`RemoteFeatureClient` 改为默认使用线程本地持久 `http.client` 连接池（保留 `urlopen/opener` 注入用于既有测试与回退，网络错误映射、有界超时不变）。
- backend 的 auth、governance、proxy 从共享默认线程池拆到独立有界执行器（默认 40，proxy 至少 32），避免短鉴权/限流任务排在慢代理调用后面。
- 正式 Nginx 多服务 101 用户（8 进程客户端、40 线程池）逐跳结果：
  - backend p95 total / auth / governance / handler：共享线程池 baseline 约 112.1 / 47.9 / 47.1 / 56.1 ms；独立执行器两轮约 86.9/132.1、24.4/24.8、22.8/22.6、47.4/36.0 ms。
  - feature-service p95 约 5.4–9.3 ms，alert-service 约 4.4–5.7 ms，data-service p95 约 5.3–5.5 ms（命中版本化读缓存的样本较少）。
  - 客户端端到端：keep-alive p50 135.7→141.1/149.0 ms、p95 208.9→240.4/251.1 ms；两轮波动明显，未达标，仍保留为缺口。
- 另测试了短期签名“主体断言”替代下游重复 SQLite 鉴权：两轮正式路径 keep-alive p95 约 274.7/293.9 ms，无稳定收益，已撤销该实验，不进入代码。原始逐跳/实验报告：`server/data/benchmarks/formal-api-hop*.json`。

## v0.7.28 入口计时、Nginx keepalive、纯 ASGI 与多 worker（2026-12-22）

- 逐跳确认主缺口为 Nginx 到 backend ASGI 入口之间及后端并发排队；Nginx→backend connect p50/p95 约 0/0–1 ms，Nginx 收到后端响应头到客户端约 1–5 ms。
- `web/nginx.conf` 增加 `upstream marketlens_backend` keepalive 64 与 `Connection ""`；`X-Nginx-Timing` 增加 `now=$msec`，配合 ASGI 入口/响应头墙钟与 `asgi_to_middleware_ms`、`asgi_to_headers_ms` 分解客户端、Nginx、Uvicorn 入口、应用处理与回传耗时。
- 生产服务请求中间件由 `BaseHTTPMiddleware` 改为纯 ASGI，减少每请求封装开销；新增 `httpx.AsyncClient` 异步代理可选路径，但同配置 A/B 中同步线程本地连接池在长连接 p95/吞吐上更好（约 44 ms/3,000 请求/s 对 88 ms/1,609 请求/s），默认保留 `sync`，异步实现保留 `PROXY_TRANSPORT=async`。
- Compose 默认 backend/feature/alert worker 为 8/4/4、data 为 1，可分别通过 `BACKEND_WORKERS`、`FEATURE_WORKERS`、`ALERT_WORKERS`、`DATA_WORKERS` 覆盖；feature-service 多 worker 通过 Redis 领导锁只让一个 worker 消费热状态触发。
- 最终默认配置两轮 101 用户正式路径（1,010 请求全部 200）：run1 新连接 p50/p95 30.7/69.5 ms、长连接 24.2/42.1 ms（3,158 请求/s）；run2 新连接 32.6/61.0 ms、长连接 23.7/112.6 ms（2,197 请求/s）。**长连接 p95 未稳定低于 50 ms，新连接 p95 两轮均高于 50 ms，目标仍未通过**。最优观测配置（backend 12/feature 4/alert 4/sync）长连接 p95 37.0 ms、新连接 61.1 ms，同样只部分达标。详见 `docs/releases/v0.7.28.md` 与 `server/data/benchmarks/formal-api-v0728*.json`。

## 结论与缺口

- 并发用户数 >100 且无错误请求已验证；**API p95 <50ms 仍未达成**，不能把服务端局部路由 p95 或历史缓存命中结果替代客户端并发结论。
- 下一步需减少正式链路重复鉴权/代理跳数、让内部服务只验证可信服务身份并复核会话，以及继续优化鉴权与目录查询路径；本次未放宽门槛。
- 复现：`PYTHONNOUSERSITE=1 PYTHONUTF8=1 conda run -n fintech python server/benchmarks/independent_user_performance.py --users 101 --rounds 5 --warmup 10 --port 18000 --output server/data/benchmarks/independent-users-v0723.json`（运行前确认端口空闲）；正式路径使用 `formal_api_performance.py --base-url http://frontend:8080 --users 101 --rounds 5 --warmup 10 --client-processes 8 --auth-database ...`。
