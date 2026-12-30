# API 响应时间优化与 v0.9.0 候选验证

2026-12-30。本文件记录 v0.9.0 最终提交候选准备批次中的 API 响应时间优化、测量口径和未完成项。v0.9.0 发布摘要见 [v0.9.0 最终提交候选](releases/v0.9.0.md)；本文件不把候选结果外推为 v1.0.0 或赛方服务器验收。

## 改动

- `server/app/core/auth.py`：新增进程内主体验证缓存。缓存以 SQLite `PRAGMA data_version` 检测其他连接提交的会话/用户变更，变更后立即失效；登出、用户创建/更新、初始化后主动清空。`AUTH_VERIFY_CACHE_TTL_SECONDS` 控制最长期限，未设置时默认关闭（0）。
- 同一文件新增 Redis 跨 worker 主体缓存：键为 token 的 SHA-256，值为签名主体与全局认证 epoch；登出、用户更新、初始化提交后递增 epoch。读取或写入 Redis 失败时静默回退 SQLite 验证；`AUTH_SHARED_CACHE_ENABLED=true` 且进程内限流器配置了异步 Redis 客户端时启用。`AUTH_SHARED_CACHE_TTL_SECONDS` 必须为 1～300 的整数秒。
- `server/app/core/governance.py`：HTTP 与 WebSocket 消息限流改用 `redis.asyncio` 异步客户端，仍在 Redis 不可用时使用既有读降级与写拒绝语义；应用关闭时关闭异步客户端。
- `docker-compose.yaml`：默认开启鉴权本地/共享缓存（30 秒安全上限），后端 worker 从 8 调到 12，目录版本读缓存 TTL 设为 5 秒；各 Uvicorn 服务关闭重复访问日志（Nginx 仍保留页面访问日志，API 的逐请求指标仍由应用中间件记录）。
- `web/nginx.conf`：`/api/` 与 `/graphql` 关闭访问日志，降低高并发请求下的日志 I/O；其他 location 保持不变。
- `.dockerignore`：补充数据/赛题目录及临时压缩包排除，并明确数据仅通过 Compose 卷挂载；`server/Dockerfile` 未增加任何数据 COPY。
- 测试：新增/补充 `test_auth.py`、`test_governance.py`、`test_packaging.py`，覆盖缓存命中、跨实例撤销、epoch 失效、过期、共享缓存参数、异步限流降级和构建上下文约束。

## 测量环境与口径

使用隔离的容器化测试栈：真实 Nginx → backend → feature/alert/data 多服务路径，Redis 限流开启，认证开启；目录数据使用本地 SQLite 存储而非正式 Compose 的 ClickHouse。数据服务、三业务服务、Nginx、Redis 均为独立容器并通过容器网络通信。测试栈为临时隔离环境，本次运行后已清理大体积数据；测试脚本副本保留在 `server/data/benchmarks/perf-work-2026-12-30/`，最终报告复制到 `server/data/benchmarks/perf-2026-12-30-*.json`（均被 Git 忽略）。

- 客户端：`server/benchmarks/formal_api_performance.py`，101 个独立合成用户、每人复用自己的 HTTP 长连接、8 个客户端进程；每轮每用户 5 个场景各请求一次，共 505 个请求；每轮前 10 轮预热；每轮要求 505 个 HTTP 200 且客户端 p95 < 50 ms。
- 对照基线（改动前镜像，冷/长连接配置为默认 8 后端 worker、无鉴权缓存、Uvicorn/Nginx 访问日志开启）：3 轮 p95 为 55.1 / 60.5 / 206.3 ms，全部请求 200，但未通过 50 ms。
- 最终候选（后端 12 worker、鉴权本地/共享缓存 30 秒、目录版本读缓存 5 秒、异步 Redis 限流、Uvicorn 访问日志关闭、Nginx `/api/` 访问日志关闭）：5 轮 p95 为 **33.9 / 34.8 / 27.8 / 26.2 / 30.2 ms**，每轮 505/505 HTTP 200，全部低于 50 ms；每轮吞吐约 4.3k～5.5k 请求/s（同机短时突发，不代表持续容量或赛方服务器 SLA）。报告：`server/data/benchmarks/perf-2026-12-30-final-w12.json`（被 Git 忽略）。
- 同一最终配置把后端 worker 改回 8 时，5 轮 p95 为 48.4 / 33.7 / 54.6 / 27.0 / 31.9 ms，第 3 轮未通过；这是把默认 worker 调到 12 的原因。报告：`server/data/benchmarks/perf-2026-12-30-final-w8.json`（被 Git 忽略）。
- 较早一轮（目录版本读缓存仍为 1 秒、其余相同）5 轮 p95 为 31.5 / 43.6 / 23.8 / 25.2 / 26.4 ms；目录版本轮询的突发会放大数据服务尾延迟，5 秒版本缓存减少了该路径干扰。

## 正确性与安全边界

- 进程内缓存不是无条件 TTL 信任：同一 worker 内通过 `PRAGMA data_version` 检测任意连接提交；跨 worker 通过 Redis epoch 的递增在登出/用户更新后失效；登出和用户更新路径还会清空本进程缓存。缓存读取失败回退数据库验证，不改变 401/403/503 错误契约。
- 共享缓存启用需要 `AUTH_SHARED_CACHE_ENABLED=true` 且限流模式为 Redis；未配置 Redis 时共享缓存不启用。`AUTH_VERIFY_CACHE_TTL_SECONDS` 默认仍为 0，Compose 显式设为 30 秒。
- 该缓存不替代回放/预警权限判断；主体中的角色、数据范围、资产/来源白名单仍按原逻辑进入 `authorize`。
- API 访问日志被关闭，但 `RequestMetrics`、应用请求指标、`/api/system/metrics`、Nginx 页面访问日志及 Nginx `X-Nginx-Timing` 保留；如需审计入口访问日志，可移除 `web/nginx.conf` 中两处 `access_log off;`，会牺牲部分吞吐/尾延迟。

## 本批验证结果

- `test_auth.py`、`test_governance.py`、`test_packaging.py` 全部通过。
- 本地 `conda fintech` 环境全量后端：`2132 passed, 1 skipped, 13 failed`，覆盖率 80.31%。13 个失败均在 `test_incremental_engine.py` / `test_p4_audit_math.py` 的浮点逐位断言；本机环境是 `numpy 2.5.5 / pandas 3.1.2`，而 `requirements.txt` 固定 `numpy 2.2.5 / pandas 2.2.3`。在按 `requirements.txt` 构建的应用镜像内复跑这两个文件得到 `24 passed`，判断为本地数值库版本漂移，不是本批鉴权/限流改动引入；本地全量套件的 13 failed 如实保留，不外推为通过。
- `docker compose config -q` 通过；`scripts/check_versions.py` 报告 8 处版本声明一致（本批已随 v0.9.0 最终提交候选升为 0.9.0）。
- 前端 Vitest `20` 个文件、`105` 项测试通过；生产构建 `662` 个模块通过。首次构建在默认 Windows 临时目录的 esbuild 清理阶段遇到 `Access is denied`（既有环境问题），把 `TEMP`/`TMP` 指到工作区临时目录后重试成功。Chrome E2E 未在本批重跑。
- 只改动了 Nginx API location 的访问日志开关，已在容器测试栈中实际启动 Nginx 验证。

## 未完成与限制

- 本次只复测了长连接验收；没有重跑新连接诊断、101 用户新连接 p95 或更长时间的稳态测试。
- 目录数据为本地 SQLite，不是正式 Compose 的 ClickHouse + MySQL + MinIO + Kafka 全栈；未在本批重新执行全量导入、bootstrap、冷启动和故障矩阵。
- 未在赛方提供的服务器上运行；数字是本地容器网络、同机客户端/服务并发下的短时结果。
- Chrome E2E `1` 项通过（40.8 秒）；`docker compose config` 与版本一致性检查已执行，完整分布式栈仍待复验。
- 本批已按用户指示进入 v0.9.0 最终提交候选准备；提交、标签和推送状态以对应发布说明为准。测试证据与原始报告保留在忽略目录中。
