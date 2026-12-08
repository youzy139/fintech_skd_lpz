# 干净环境 Compose 与空卷验收（2026-12-06）

## 范围与边界

本批基于 `0f7f39ce70dca6c23b598738464345db2cd3e8da` 和受控工作区修改，现作为 `v0.6.14` 测试版本地提交并创建新标签；用户于 2026-12-08 明确授权提交和升版，发布时未授权推送，不是 `v1.0.0` 正式交付。

目标是把主编排统一为赛题要求的 `docker-compose.yaml`，在干净源码、隔离 Compose 项目和全新卷上验证首次管理员、真实全量导入、Nginx、数据/特征/预警服务、本地/Kafka/Flink 历史回放、关闭恢复及 Redis 故障。原始赛题目录和预处理摘要均只读挂载；未对任何既有项目执行 `down -v`，未删除既有运行卷。

干净源码位于被 Git 忽略的 `server/data/compose-clean-20261206b-0f7f39c/`。隔离项目使用 `marketlens-clean-20261206*` 独立名称，验收驱动位于被忽略的 `server/data/compose_clean_acceptance.py`。管理员密码和会话令牌不写入文档或日志；一次性初始化凭据没有输出。

## 受控修改

- `compose.yaml` 重命名为 `docker-compose.yaml`，不维护重复主配置；同步 `scripts/check_versions.py`、CI、README、架构与操作文档。
- 新增 `.gitattributes`，仅强制 `*.sh` 使用 LF，防止 Windows 检出后容器执行 `/bin/sh\r`。
- `market_core/domain/source_quality.py` 的规范化记录摘要与 SQLite 写入路径一致使用 `default=str`，支持 Excel 原始 `datetime/date` 字段；`allow_nan=False` 保持不变。
- `server/tests/test_catalog.py` 新增真实 Excel 日期单元格完整导入回归，核对事件日期、原始时间字符串和内容摘要。
- 文档明确普通 `down` 后用 `up -d --wait` 恢复；不要对含一次性初始化任务的整套编排直接 `restart`，因为该命令不会重新按 `depends_on` 排序。

## 失败与根因记录

1. 第一次构建在 MinIO 固定源码的 Go 模块校验阶段访问 `proxy.golang.org/sumdb` 被拒绝。按既有部署文档临时使用 `GOPROXY=https://goproxy.cn,direct` 和 PyPI 镜像，不关闭校验、不改变固定版本。
2. 后续 ClickHouse 报 `exec /entrypoint.sh: no such file or directory`。主工作区和 Git blob 均为 LF，但本机 `core.autocrlf=true` 的干净导出及镜像内脚本为 CRLF；通过 LF Git 属性和重新导出修复。
3. 真实空卷导入中，`公众号.xlsx`、`商品期货日成交额.xlsx` 和 `指标集1_数据.xlsx` 因规范化内容摘要无法序列化 `datetime` 失败。新增测试先复现同一异常，修复后相关 17 项测试通过。
4. 其他重试包括 npm 包下载和 Docker 镜像元数据网络超时。网络失败与应用缺陷分开记录，不用旧镜像或旧数据库冒充空卷成功。
5. 直接对整套编排执行 `restart` 时，Kafka 主题初始化、Flink JAR 上传、预警和 Nginx 出现依赖未就绪错误。改用普通 `down`（不带 `-v`）后 `up -d --wait`，由 Compose 重新执行依赖顺序后通过。

## 已完成实机验收

### 全量导入与发布

项目 `marketlens-clean-20261206c` 的全新卷结果：

- 1,046 个文件全部新导入，0 跳过、0 失败，本地导入与模型快照耗时 752.182 秒。
- 公众号 7,218 条、商品成交额 1,924 条、隐名指标 104,122 条均成功；三类 Excel 不再出现 datetime 错误。
- 在线发布 1,046 个来源并核对 1,046 个 MinIO 对象，共 1,556,492 条逻辑记录、20,040 条状态日特征、3,340 个状态日。
- 数据、特征、预警、主后端和 Nginx 均健康；宿主机 Nginx 首页、主后端健康和 readiness 均为 HTTP 200。

### 首次管理员、Nginx 与三通道

- 通过一次性初始化凭据创建隔离管理员成功；管理员身份、全量目录和三个业务服务 readiness 通过。
- 在真实 2026-04-30 交易日分别完成本地、Kafka、Flink 历史回放，Nginx WebSocket 均收到对应会话快照。
- 三个通道的状态均为 `下跌承压 · C0`。逐日结果在 `1e-12` 数值容差下一致；本地与 Flink 完全一致，本地与 Kafka 仅 `state.confidence` 存在约 `1.4e-16` 浮点尾差。该一日正确性核对不是性能或金融效果证明。

### 关闭恢复与 Redis 故障

- 普通 `down` 后 `up -d --wait` 通过；1,046 个文件全部跳过重导，管理员身份与已保存 Flink 回放结果保持一致。
- 停止 Redis 后，已认证核心目录查询继续返回 1,556,492 条记录，回放创建按失败关闭返回 503。
- 恢复 Redis 后，管理员登录、readiness 和已保存回放再次通过。

### 最终全新卷 `up --build`

项目 `marketlens-clean-20261206d` 已从全新卷执行 `docker compose up --build -d --wait` 并成功：1,046 个文件全部新导入、0 跳过、0 失败，本地导入与模型快照耗时 762.335 秒；1,046 个来源与对象全部发布核对，共 1,556,492 条记录、20,040 条状态日特征和 3,340 个状态日。十一个默认服务健康，JobManager 健康、TaskManager 运行，Kafka 初始化、Flink JAR 上传与 bootstrap 均成功退出；首次管理员创建、Nginx、全量目录和三个业务服务 readiness 再次通过。该结果与前一项目的三通道、关闭恢复和 Redis 故障证据共同关闭本批干净环境一键启动红线。

## 自动化与工具链

- 后端完整回归：306 项通过，分支统计总体覆盖率 80.92%。
- 前端：76 项通过；固定 5174/18000 Chrome E2E 1 项通过。
- `web/Dockerfile` 在 Node 22.14.0 干净构建通过，Flink 镜像构建中的 Java 6 项测试通过。
- 宿主机 Node 24.15.0 的 `npm run build` 两次在 Vite/esbuild 临时文件清理阶段报 `Access is denied`；支持的 Node 22 Docker 构建通过，不能将宿主机失败改写为成功。
- 功能验收时 `python scripts/check_versions.py` 通过，八处版本声明均为 0.6.13；最终发布更新为 0.6.14 后再次执行版本一致性和差异检查，结果以发布说明为准。
- 当前 npm 官方审计在 `vitest → jsdom → ws` 测试依赖链报告 3 个高危漏洞，通告为 `GHSA-37g9-w4hg-h9qr`，审计显示无可用修复；`npm audit --omit=dev` 的生产依赖结果为 0 个已知漏洞。未强制降级或忽略；后续远端 frontend CI 仍可能因完整审计失败。

## 追加：私有预置管理员交付

- 新增可选 `AUTH_INITIAL_ADMIN_USERNAME/PASSWORD`，只在身份库没有任何账号时创建管理员；已有账号时忽略，不重置密码。未配置或密码为空时保留原一次性注册流程，源码与 `.env.example` 不含通用密码。
- 认证行为测试覆盖首次创建、重复启动不重置、四个服务并发初始化及弱密码拒绝，共 16 项通过；完整后端回归为 306 项、覆盖率 80.92%，默认 E2E 的一次性注册流程再次通过。
- 固定预览使用被忽略的 `server/data/preview-admin.json` 与 `server/data/preview-auth/auth.db`。首次直接登录和停止后端后使用同一管理员再次登录均通过，`/api/auth/status` 为 `setup_required: false`。用户名是 `marketlens-admin`，密码只在私有文件中交付，不在本文或回复中复述。
- 当前后端 Docker 镜像已重建。独立全新身份卷中自动创建管理员通过；第二次注入不同预置密码后，原密码仍可登录且新密码无效，证明已有卷不会被重置。测试使用隔离卷，未读取或修改正式账号库。

## 保留缺口

- 本批不证明 API `<50ms`、持续吞吐 `>100000 条/秒`、端到端 `<100ms`、多节点高可用或正式容量。
- 不生成真实金融事件标注，不改变状态标签或 episode 口径；ARI 和 confidence 仍不是金融事件准确率。
- 本批发布时仅获本地提交和升版授权；后续远端 main 与 `v0.6.14` 标签均已指向 `fac6a07c683462bed3014d2f7d6ebcae7675607e`。工作流 `48054303109` 的 backend、browser-e2e、flink 成功，frontend 因完整 npm 审计失败，containers 跳过，不能宣称五项通过；详见 `docs/v0.9.0-candidate-acceptance-checklist.md`。
- 完整空卷验收发生在预置管理员追加之前；追加后只完成固定预览登录/重启和独立 Docker 身份卷专项，没有再次执行完整全量空卷 Compose。
- 整套 `restart` 已实测会绕过依赖顺序，不作为支持的恢复方式；普通 `down` 后 `up -d --wait` 已通过。
- 竞赛 PDF/MP4 终稿、团队信息、模型金融效果和正式性能仍未关闭；课程汇报材料不能替代竞赛终稿。
