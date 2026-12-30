# v1.0.0 全新空卷 Compose 与基准复跑验收记录

2026-12-31。记录用户授权的最终技术验收：在提交 `7352885` 上重跑 `FEATURE_VISIBLE` 两档，并以 `v1.0.0` 工作树在全新 Compose 项目和全新卷完成 13 个服务、真实导入、认证管理员与仓库归档回退验证。脱敏证据随仓库保存在 [docs/evidence/v1.0.0](evidence/v1.0.0/)；一次性凭据、管理员密码、原始赛题数据与运行数据库不进入 Git。

## 1. 基准复跑

- 源码提交：`7352885a1721305fe8b1aafa11c5871f535277d3`（`v0.9.3`）。
- 从该提交构建 `marketlens-backend:feature-visible`、`marketlens-flink:feature-visible`，项目 `mlfv-v093-latency-20261231` 与 `mlfv-v093-throughput-20261231` 各使用全新卷；运行结束均执行只针对该项目的 `down -v`。
- 环境：Windows 11、Docker Desktop 4.97.0、Docker Engine 29.9.2、可见 24 逻辑核、主机 31.4 GiB 内存、Docker 16 GiB 内存；“高吞吐档”与“低时延档”均不开放宿主端口，顺序运行，不并行。
- 共同负载：8 路 × 39 个合成资产、60 个历史价格面板、20 秒、稳态第 10～30 秒、Redis 批次 256、Checkpoint 周期 5000 ms。

| 档位 | 计划输入 | 运行 ID | 记录 / 回读 | 全程完成 | 稳态完成 | 稳态 p95 / p99 | 稳态积压 | 参考目标（吞吐 / p95 / 积压） |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | --- |
| 吞吐档 | 8×13,000 = 104,000 条/s | `714316f2fa894e3299028b2e8f1e1c81` | 2,080,000 / 2,080,000 | 103,992.1 条/s | **104,054.8 条/s** | **39.42 / 77.72 ms** | 429→153 | true / true / true |
| 低时延档 | 8×5,000 = 40,000 条/s | `c91bdd58824343388c8bed17f2dc3f5e` | 800,000 / 800,000 | 40,002.9 条/s | **40,000.0 条/s** | **2.29 / 3.14 ms** | 0→0 | false / true / true |

- 吞吐档稳态窗口最大 121.70 ms；整轮 p95 95.34 ms、p99 283.28 ms、最大 446.81 ms；稳态窗口结束时仍有 169 条尚未发送的尾部，已计入报告但不混同为“已发送未可见”的积压。
- 两档各 8 个并行作业最终输入位点等于目标、全部输出逐键 `MGET` 回读一致、失败 Checkpoint 为 0、Savepoint 成功。
- 归档：`server/app/resources/feature_visible_profiles.json`；原始报告 SHA-256 吞吐档 `6a4bcd675e6fa0137ede55abe5468b982fbd03b46859a4233e4e31a80e90363a`，低时延档 `a3a3692fd2ebe289c791d3ba4948f3a2c5ae22592291afddcedc46dd5e644933`；驱动 SHA-256 `15f297e79f2b009f3bb1d3098aeb9fcb66799469e64084605988ab4c5c572674`。
- 证据：[基准汇总](evidence/v1.0.0/benchmark-summary.json)、[吞吐档原始报告](evidence/v1.0.0/benchmarks/714316f2fa894e3299028b2e8f1e1c81.report.json)、[低时延档原始报告](evidence/v1.0.0/benchmarks/c91bdd58824343388c8bed17f2dc3f5e.report.json)。

该口径只包含 Kafka → Flink 增量特征 → Redis 可读，不含模型、预警、持久化、审计或正式回放。单轮 20 秒隔离观测不等于长期或完整业务 SLA。

## 2. 首次空卷启动失败与修复

失败事实与根因记录如下，不把失败命令改写为成功：

1. 第一次包装命令把 `--progress` 放在 `up` 之后，Docker 报 `unknown flag: --progress`，0.3 秒退出，未创建容器或卷；随后移除该参数。
2. 第二次构建在 MinIO 的 `go install` 下载 `cel.dev/expr@v0.23.1` 时遇到 `goproxy.cn` 返回 `unexpected EOF`，Compose 在创建业务容器前退出；代理恢复后重试同一构建成功。
3. 第三次实际启动暴露真实缺陷：官方研究摘要中两个原始文件名 UTF-8 长度分别为 **273 / 256 字节**，超过 Linux 单路径分量 255 字节上限；Windows Docker Desktop 对原始目录列表返回 `EIO`。旧 `prepare-research --optional` 只打印“未发现研究摘要”并退出 0，`bootstrap` 只发现 46 个非摘要输入文件，不能产生 1,046 文件。该尝试在导入未完成时停止并删除本项目新卷，日志保留。

修复：

- 新增纯标准库共享模块 `server/app/services/research_sources.py` 与宿主机入口 `scripts/prepare_research.py`。宿主机从只读原始摘要生成短文件名 Markdown、原名 sidecar 与清单，输出到被 Git 忽略的 `server/data/container-sources/research`；原始文件不改写。
- 启动脚本 `start.ps1` / `start.sh` 在 Compose 前运行该准备步骤（可用 `MARKETLENS_PYTHON` 指定 Python 3）。`prepare-research` 一次性服务读取宿主机派生目录，校验清单与文件后同步到独立命名卷；主编排移除 `--optional`，失败时直接阻止 `bootstrap`。
- 新增行为测试覆盖长中文文件名准备、sidecar 保留原名、sync 幂等、主入口使用宿主机清单与 Compose 挂载约束。

修复验证：宿主机从原始目录生成 1,000 个 Markdown + 1,000 个 sidecar + 1 个清单，共 2,001 个文件，最长文件名 44 字节；`prepare-research` 在成功启动中报告 `{'sources': 1000, 'copied': 2000, 'unchanged': 0, 'removed': 0}`，后端运行容器看到 2,001 个文件。

## 3. 全新项目与空卷最终结果

项目名 `marketlens-v100-fresh-20261231`；命令 `docker compose -p marketlens-v100-fresh-20261231 -f docker-compose.yaml up -d --build --wait`；构建使用 `PIP_INDEX_URL` 与 `GOPROXY` 的可用镜像，未修改依赖版本或源码。最终退出码 0，耗时 **1,214.7 秒**。

- `prepare-research` 与 `bootstrap` 均退出 0。
- 真实导入：新导入 **1,046**、跳过 **0**、失败 **0**，耗时 **796.0 秒**；模型快照完成。
- 在线发布：`selected=1046, published=1046, skipped=0, objects_verified=1046, records=1556492, features=20040, states=3340, alerts=1102`。
- 13 个服务：11 个长期服务全部 healthy；两个一次性服务 exited 0。镜像为本次工作树构建的 `marketlens-backend:1.0.0`、`marketlens-frontend:1.0.0`、`marketlens-clickhouse:25.8.4.13`、`marketlens-minio:2025.09.07`，以及固定的 `mysql:8.4.13`、`redis:8.0.5-alpine`、`apache/kafka:4.3.2`。证据：[服务状态摘要](evidence/v1.0.0/compose-services.json)。
- Nginx：根路径 200，`Server: nginx/1.27.4`；`/api/health` 版本 `1.0.0`，`/api/health/ready` 为 `ok`。
- 管理员与权限：Compose 固定开启认证，初始 `setup_required=true`；用一次性初始化凭据创建 admin 成功，`/api/auth/me` 校验为 admin，`setup_required=false`；匿名访问性能接口 401。一次性凭据与管理员密码只在被 Git 忽略的私有目录短暂保存，不进入文档、仓库或证据 JSON。
- 真实数据检查（认证管理员）：`/api/home/summary` 返回 39 个有效资产、3,340 个状态日、1,102 条预警；`/api/data/summary` 与分页接口返回 1,046 个文件、1,556,492 条记录、0 个导入错误，research 分组 1,000 个文件、1,000 条记录。证据：[API 验收](evidence/v1.0.0/api-acceptance.json)。
- 干净环境归档回退：容器内没有本机压测报告目录；性能接口两档均 `source=archive`，吞吐档 `714316f2fa894e3299028b2e8f1e1c81` / 104,054.8 条/s / p95 39.421989 ms / `git_revision=7352885a1721...`，低时延档 `c91bdd58824343388c8bed17f2dc3f5e` / 40,000.0 条/s / p95 2.292940 ms，没有填充本机结果。
- 真实 Chrome：管理员登录、系统页、页脚 `v1.0.0`、高吞吐档与低时延档两组并列、两档切换、仓库归档标签、源码与驱动摘要、移动端无横向溢出共 18 项断言通过、无 pageerror；证据：[浏览器验收](evidence/v1.0.0/browser-acceptance.json) 与[归档回退面板截图](evidence/v1.0.0/system-profiles-archive.png)。
- 按赛事方答复与用户最终要求恢复“高吞吐档 / 低时延档两组并列”后，仅重建 `marketlens-backend:1.0.0` 与 `marketlens-frontend:1.0.0`，在同一全新卷上强制重建这两个服务并重新通过上述浏览器验证；数据导入、研究摘要同步、认证身份库和 13 个服务拓扑未重做或清除。完整空卷启动结论仍来自此前同一工作树的构建（除上述前端/说明文案外无导入与计算改动）。

## 4. 本轮未覆盖的边界

未在本次全新 Compose 栈重跑 local/Kafka/Flink 三通道真实历史回放、101 用户 API 并发与慢连接、完整故障注入、升级回退和长时间容量；`compose.flink.yaml` 只做配置检查。P5 真实金融事件标注、P6 外部合规确认及完整 P4/P5 正式门槛仍保持原状态，不因软件 `v1.0.0` 发布而关闭。
