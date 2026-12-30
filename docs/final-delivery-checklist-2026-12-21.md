# 最终交付材料与验收状态清单（2026-12-21）

> **2026-12-30 更新**：本文件是 2026-12-21 历史快照；API p95 缺口已由 v0.9.0 最终提交候选的隔离长连接验证覆盖（101 用户 5 轮 p95 33.9/34.8/27.8/26.2/30.2ms，目录层为本地 SQLite），但完整分布式栈、新连接、真实标注、外部合规和正式提交仍未关闭。当前状态见 [v0.9.0 最终提交候选](releases/v0.9.0.md)。

## 1. 当前代码与远端状态

| 项目 | 状态 |
| --- | --- |
| 已提交基线 | `main` 当前合并提交 `1deb8f634eb4de4c5ddd5a0a28ffc666ecd54429`（v0.7.25，身份库 WAL 优化）；v0.7.24 合并提交 `8a219e9`；文档提交 `0f4476c` 已推送并触发 main CI 运行 `50831537047` 五项成功；本地 main 已同步到 `1deb8f6` |
| 远端 CI | v0.7.25 PR [#2](https://github.com/youzy139/fintech_skd_lpz/pull/2) 运行 [50832441183](https://github.com/youzy139/fintech_skd_lpz/actions/runs/50832441183) 五项成功；`main` 合并提交 `1deb8f6` 的推送运行 [50834891345](https://github.com/youzy139/fintech_skd_lpz/actions/runs/50834891345) 首次 flink 因 Maven Central HTTP 429 失败，重跑失败任务后第二次五项均 `completed/success`；失败记录保留 |
| 热链路扩展 | 已发布为 v0.7.24 并合入 main：连续 3 日（同一 Flink 作业/主题，9 条特征、3 决策、3 Outbox、18/18 位点、Checkpoint 失败 0、Savepoint 成功）；正式 feature-service 已挂载 `HotStateRuntime` 和 `GET /api/hot-state/decisions`，默认栈真实 Redis 触发验证 `decisions=1/outbox=1` 且重复触发幂等 |
| 说明 | v0.7.23 不含模型、预警或持久化；新热链路扩展是独立合成基准，不切换正式历史回放、默认 API 或 P4 严格路径 |

## 2. 本轮完成的专项

| 专项 | 结果 | 证据 |
| --- | --- | --- |
| FEATURE_VISIBLE 热特征 | 8 路合成 39 资产、20 秒运行：吞吐轮稳态 104,003.8 条/s（积压 493→487）；延迟轮 40,000 条/s 下稳态 p95 6.92 ms；100k 计划 A/B 稳态 37,018.9 → 99,998.4 条/s（2.70×）；四轮共 6,880,000 条全部逐键回读一致 | `docs/feature-visible.md`、`docs/releases/v0.7.23.md`、`server/data/feature-visible/<run>/report.json` |
| 热链路状态/预警/持久化 | 3 条报价 + 2 个触发（去重）：触发→状态就绪 50.30/58.21/51.95 ms，触发→决策可见 53.50/61.52/55.31 ms；每轮 3 条确定性预警、decisions=1、outbox=1、Checkpoint 失败 0、Savepoint 成功 | `docs/hot-state-chain.md`、`server/data/feature-visible/state-chain-<run>/report.json` |
| 默认 Compose 全新项目一键启动 | 全新项目 `ml-compose-0723`、全新卷，`up -d --build --wait` 退出码 0；1,046 文件、0 跳过、0 失败、766.8 秒；1,556,492 条记录、1,046 对象核对；Nginx/后端 readiness 200；首次构建 MinIO Go 代理失败日志保留；复验后普通 `down` 保留卷 | `docs/clean-compose-v0723-2026-12-21.md`、`server/data/tmp/default-compose-v0723*.log` |
| 101 独立用户 API 并发 | v0.7.26 增加身份连接复用、工区批量写队列、远程目录版本化读缓存并测量正式路径：本地阶段诊断新连接 p95 134.96 ms、长连接 318.19 ms；正式 Nginx 多服务路径（40 线程、8 进程客户端）新连接 p95 393.49 ms、长连接 p95 240.54 ms（p50 148.14 ms、608.01 请求/s），1,010 请求全部 200；**API p95 <50 ms 仍未通过** | `docs/api-concurrency-2026-12-21.md`、`server/data/benchmarks/formal-api-v0726.json` |
| v0.7.23 本地回归 | 后端 2,115 通过、1 跳过，分支覆盖率 82.01%；Java 54 项；前端 20 文件/105 项、662 模块构建；固定端口 Chrome E2E 1 项；版本八处一致；三套 Compose 配置；v0.7.23 Flink/后端镜像构建及 1 路冒烟 | `docs/releases/v0.7.23.md`、`server/data/tmp/*v0723*.log` |
| 热链路扩展定向验证 | Flink Java 全量 **55 项通过**（含状态触发 5 项）；当前工作树后端完整回归 **2,119 项通过、1 项跳过，分支覆盖率 82.01%**（741.73 秒）；真实隔离栈三轮通过 | `docs/hot-state-chain.md`、`server/data/tmp/java-chain-full.log`、`server/data/tmp/pytest-chain.log` |

## 3. 必须提交材料状态

| 材料 | 当前状态 | 提交前仍需完成 |
| --- | --- | --- |
| 产品与技术方案 PDF（≤40 页） | 2026-12-21 已更新 `docs/submission/product-technical-design.md` 并生成 `server/data/release/MarketLens-product-technical-draft.pdf`（11 章节候选稿）；含 v0.7.23 性能口径、API 缺口、默认 Compose 与热链路扩展边界 | 填写团队名称、成员、分工、参赛编号；人工通读并冻结最终提交数字与日期 |
| 源代码 Git 仓库 | 分支已推送，PR #1 五项 CI 成功；Dockerfile、`docker-compose.yaml`、README、测试与 CI 均存在 | 经团队验收后将 v0.7.23 及本地扩展整理合入 `main`（或指定发布分支），核对 main CI；不要让 PR 长期停留在交接分支 |
| 演示视频（MP4，1080p，≤5 分钟） | 仓库内 `deliverables/MarketLens-v0.6.13-四分钟课程汇报.mp4` 为 v0.6.13 旧内容，不能作为当前版本终稿 | 按当前版本重新录制/配音/字幕，控制在 5 分钟内并复核 1080p；本环境未生成新视频 |
| 团队信息与真实模型效果 | 团队信息为占位符；真实金融事件标注、独立复核与效果报告仍未完成 | 团队填写真实信息；完成 P5 标注与复核，或如实写“不可评估”；不得编造准确率或效果 |
| 外部合规与正式部署确认 | P6 外部确认、正式版完整故障矩阵/升级回退、长期容量等未全部关闭 | 按 `docs/release-readiness.md` 与候选清单继续关闭；不得把本文件当作 v1.0.0 验收 |

## 4. 真实标注/效果与正式故障、容量复验状态

| 项目 | 本批实际状态 | 原因/下一步 |
| --- | --- | --- |
| 真实金融事件标注（P5-01～P5-03、P5-05～P5-07） | **未完成** | 需要团队真实领域人员给出公开时间/时区、来源、独立复核与争议处理；仓库只有评估协议草案与 `alert-episode-v1` 算法（P5-04），本批未编造标签或指标 |
| 模型金融效果报告 | **不可评估** | 没有经过独立复核的真实事件集；ARI、confidence、确定性预警条数不能替代准确率/召回率/收益结论 |
| 正式故障矩阵（Kafka/Flink/Redis/业务服务/升级回退） | **本批未重跑** | 现有历史 P2/P3 记录绑定旧候选；本批仅完成新热链路的校验拒绝、重复触发幂等、多日 seed 逆序拒绝和失败注入样例；需在新的隔离项目/卷上按 `docs/v0.9.0-candidate-acceptance-checklist.md` 重新执行 |
| 正式容量/多节点/长时稳态 | **本批未重跑** | FEATURE_VISIBLE 104,003.8 条/s、延迟 6.92 ms 及 API 101 用户结果均为本机单机隔离记录；未证明赛方服务器或长时/多节点容量；API p95 <50 ms 仍不达标 |
| 本地 main 引用与文档提交 | 本地 main 已同步到 `1deb8f6`，文档提交 `0f4476c` 已推送并完成 main CI；v0.7.25 合并与 CI 已记录 | 无 Git 同步阻塞 |

## 5. 下一步建议顺序

1. 团队审阅本地热链路扩展与 `docs/hot-state-chain.md`，确认后再整理为新版本提交（当前未擅自提交）。
2. 将热链路扩展与 v0.7.23 按项目验收规则合入发布分支并触发 main CI；更新 `web`/`server`/`flink`/Compose 版本声明与标签。
3. 继续缩短 API 并发尾延迟（鉴权/目录查询/线程池拆分），在真实 Nginx/三业务服务路径复验 101 用户。
4. 完成团队信息、更新 PDF 终稿、重录 1080p 演示视频、补齐真实金融事件标注或披露不可评估，并复核最终提交包。
