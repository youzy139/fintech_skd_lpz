# 性能验收快速路径：高吞吐档与低时延档

2026-12-30。本文给审核人一条最短路径，用来验证 `FEATURE_VISIBLE` 热特征口径下的 **104,003.8 条/s 持续吞吐**和 **40,003 条/s 负载下 p95 6.92 ms**两组结果。它们是分开测量的两个档位，不是同一负载同时达标。

## 1. 在前端直接查看

1. 用具有管理员权限的账号登录 MarketLens。
2. 打开系统管理中的 `/#/system`，或从管理中心进入“系统监控”。
3. 找到“热特征性能档位”面板。默认显示**高吞吐档**：
   - 稳态吞吐 **104,003.8 条/s**，稳态 p95 **590.90 ms**；
   - 计划输入 104,000 条/s，Redis 批次 256；
   - 回读 2,080,000 条，积压 493 → 487；
   - 吞吐 >10万条/s 为“达到”，稳态 p95 <100 ms 为“未达到”。
4. 点击**低时延档**，面板切换为：
   - 稳态吞吐 40,003.0 条/s，稳态 p95 **6.92 ms**；
   - 计划输入 40,000 条/s，Redis 批次 256；
   - 回读 800,000 条，积压 102 → 72；
   - 吞吐 >10万条/s 为“未达到”，稳态 p95 <100 ms 为“达到”。

面板里的档位按钮**只切换已保存报告的查看内容，不会启动压测**，也不是一个新的主站 API。正式业务回放、模型、预警和持久化路径不因切换按钮而改变。页面会标明证据来源：本机有完整报告时显示“本机最近”，没有本机报告时显示“仓库归档”。

演示时可以明确说：

> 这是 `FEATURE_VISIBLE` 口径下的两个独立性能档位。吞吐档用批量写入和 104,000 条/s 的输入计划达到 104,003.8 条/s，同时接受 590.90 ms 的稳态 p95；低时延档在 40,000 条/s 输入计划下达到 6.92 ms。赛方允许吞吐和端到端时延分别测试，所以不把两档合并成同一负载同时达标。该口径只计算 Kafka → Flink 增量特征 → Redis 可读，不含模型推理、预警、持久化或审计。

## 2. 复现命令

压测需要 Docker Desktop（或 Docker Engine + Compose v2）。使用全新的 Compose 项目和新卷，不开放宿主端口；具体镜像构建和前置检查见 [FEATURE_VISIBLE 热特征基准](feature-visible.md#隔离复现)。完整命令如下，分别运行两个档位：

```bash
# 高吞吐档：8 路 × 13,000 条/s，Redis 批次 256
docker compose -p "$project" -f compose.feature-visible.yaml run --rm --no-deps \
  driver --profile throughput

# 低时延档：8 路 × 5,000 条/s，Redis 批次 256
docker compose -p "$project" -f compose.feature-visible.yaml run --rm --no-deps \
  driver --profile latency
```

两档均由压测驱动写入 `server/data/feature-visible/<运行 ID>/report.json`。系统页只读取经过白名单筛选的最近完整报告摘要；原始完整报告仍留在被 Git 忽略的运行目录，不进入仓库或镜像。

## 3. 仓库内的验收证据

- 前端入口：[FeatureVisibleProfilesPanel.tsx](../web/src/FeatureVisibleProfilesPanel.tsx)，只读接口为 `GET /api/system/feature-visible-profiles`。
- 脱敏最终验收归档：[feature_visible_profiles.json](../server/app/resources/feature_visible_profiles.json)。
  - 高吞吐档运行 ID：`9ceb0ab34a1c407faa48775293d96b5a`；
  - 低时延档运行 ID：`c903ffff1bc1460d8b06292783c6e6fd`；
  - 归档保存了运行 ID、测量参数、稳态吞吐、p95/p99、积压变化和目标判定，以及原始报告 SHA-256，不包含宿主凭据或账号信息。
- 完整口径、四轮对比和失败留档：[feature-visible.md](feature-visible.md)。
- 方案材料中的同口径摘要：[产品技术方案 §9.1](submission/product-technical-design.md#91-v0723-feature_visible-热特征参考结果隔离合成)。

干净仓库没有 `server/data/feature-visible` 时，面板显示“仓库归档”而不是伪造“本机结果”；如果本机重新跑过压测，则优先显示本机最近一份完整报告。

## 4. 审核时不要越过的边界

- 不声称 **104,000 条/s 与 p95 <100 ms 在同一稳态负载下同时达标**：吞吐档的稳态 p95 是 590.90 ms，低时延档的稳态 p95 是 6.92 ms。
- 不把 `FEATURE_VISIBLE` 说成完整业务系统吞吐：它不含模型、预警、SQLite/Outbox、独立审计、Flink 事务副本和 FINAL，也不关闭 P4 严格链路。
- 不把本机结果承诺为赛方服务器的保证值：数字依赖主机、资源配额、JVM 预热和并发干扰；审核人重跑后以新生成的 `report.json` 为准。
- 不把档位按钮说成压测启动按钮或默认业务模式开关。
