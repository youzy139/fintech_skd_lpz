# MarketLens 项目接手关键词

> **2026-12-21 起先读 [当前项目交接快照](handoff-2026-12-21.md)。**本文更新于 2026-12-16，以下内容保留为历史关键词和旧提示词；不要直接复制旧提示词代替最新快照，实际状态以 Git、最新证据和交接快照为准。

2026-12-21 [v0.7.23 FEATURE_VISIBLE 热特征基线](releases/v0.7.23.md)与[容量基准](feature-visible.md)记录 Kafka→Flink 增量特征→Redis 可读的独立口径。最新提交与本地回归见发布说明；正式回放、P4 严格链路、原始数据只读和端口约定均不变。

**v0.7.4 测试版**　[独立实时计算基准](realtime-features.md)通过专用主题验证 Flink 收盘价特征。生产回放仍用 Python，P4 和 P6-06 保持开放。代码对照为 v0.7.1（d03ef40），完整候选证据仍绑定 fb53abf。

更新日期：2026-12-16。本文供下一位接手模型快速建立上下文，不能替代 `AGENTS.md`、`CLAUDE.md` 和实际代码。复制关键词后仍须阅读链接文档、检查 Git 工作区和复核当前数据，不能把本文数字当作未来批次的复验结果。

2026-12-16 **[v0.7.1 测试版](releases/v0.7.1.md)** 保留真实三通道和 5000ms 周期检查点。单日含首轮 Flink p95 降低 44.6%，收尾变慢，Kafka 整体尾延迟未改善。P4 仍开放，本轮停止调参。上次完整候选验收绑定 `fb53abf`，未覆盖本版。

2026-12-15 **当前候选复验结论**：`v0.7.0` 提交 `fb53abf12bc720d713d44901e6d2019c6db31fd4` 已重新冻结候选并完成 P1、P2、P3-01～P3-07 全流程真实验收；远端 `MarketLens CI` 运行 `49541592374` 第 1 次运行五项均成功。P3-01～P3-03 升级/备份/回退、P3-04～P3-06 故障矩阵和真实 Nginx/Kafka/Flink 的 P3-07 backlog 均通过，P3-07 输入消费组最终原始/业务 LAG 均为 0，P3-07 已勾选、P3 整体关闭；P1/P2/P3 证据索引 `complete=true`。旧 `a1b2faf` 失败证据保留，不参与本次结论；P4/P5/P6/P7 未关闭项仍阻塞 `v1.0.0`。当前结果以 [候选验收清单](v0.9.0-candidate-acceptance-checklist.md) 为准。

2026-12-15 此前整理批次为 v0.7.0 测试版：用户要求升版并授权修改 Flink 作业关闭路径及服务端调用、新增回归测试。正常完成的 Flink 回放现在在 Savepoint 停止前触发并等待最终 Checkpoint，并等待输入消费组 `marketlens-flink-{run_id}` 的已提交位点覆盖本运行输入；最终 Checkpoint 或位点提交失败会使回放关闭失败但仍执行停止清理，暂停、租约丢失等未完成关闭保持原语义。本批实际验证为 Flink/Kafka 专项 22 项、完整后端 **394 项通过、1 项跳过、分支覆盖率 81.81%**，Node 22.14.0 前端 83 项与 652 模块构建、固定端口 Chrome E2E 1 项、两套 Compose、本地 Java 6 项和八处版本声明通过。上述为 v0.7.0 开发批次的本地回归；2026-12-15 已以提交 `fb53abf` 重新冻结候选并完成 P1/P2/P3 与 P3-07 真实复验，P3-07 已勾选、P3 整体关闭。先读 `docs/releases/v0.7.0.md` 与 `docs/v0.9.0-candidate-acceptance-checklist.md`。

此前 v0.6.30 测试版与候选 `a1b2faf6527869610a53971e1edaaed6e540185d` 的 P1、P2 与 P3-01～P3-06 已有证据，远端 CI 运行 `49340019468` 五项成功；P3-07 因 Flink 输入消费组最终 offset 未提交（原始/业务数据 LAG=12）失败，仍保持未勾选、P3 未整体关闭，P3 剩余项索引与合并 P3 索引均 `complete=false`。旧证据保留，但不能替代本批修复后的新候选复验。详见 `docs/releases/v0.6.30.md`。

2026-12-13 此前发布基线为 v0.6.29 测试版：完成 P6-05 文本时间审查和 `context-time-v1` 防护，新闻、脱敏指标、研究摘要和社媒继续排除在核心判断之外。独立候选后端 **387 项通过、0 项跳过、分支覆盖率 81.75%**，前端 **20 文件／83 项**、Node 22 干净安装审计 0 漏洞、652 模块生产构建、完整前后端镜像和两套 Compose 配置通过。准确代码提交与标签均为 `3b405c3d5b44f8782378e9fb7d8960e364c25a0b`，工作流 `49117903648` 第一次运行五项 CI 均成功。先读 `docs/releases/v0.6.29.md` 与 `docs/p6-text-time-acceptance-2026-12-13.md`。

P6-06 纯文档职责审查已提交：冻结 `flink-python-responsibility-v1`，后端 Flink／Kafka 契约 17 项通过；本地 Java 复验停在 Maven 依赖准备阶段，没有本批 Java 通过结果。工程职责审查已完成，竞赛方对混合实现的可追溯认可仍缺，详见 `docs/p6-flink-responsibility-2026-12-13.md`。

此前 v0.6.28 完成 P6-04 生命周期，真实 MinIO、临时 SQLite 和合成来源的 9 项检查通过，250 条审计归档 150、在线保留 100、恢复 250，统计重算、上传失败保护、派生删除和原始合成文件保全通过。真实演练使用既有 `0.6.26` 业务容器，只复制当前驱动执行，不是该版准确镜像验收。独立候选后端 **376 项通过、0 项跳过、分支覆盖率 81.67%**，前端 **20 文件／83 项**、Node 22 干净安装审计 0 漏洞、652 模块生产构建和两套 Compose 配置通过。未读取或修改赛题原始文件，未删除正式数据，未启用生产自动删除。先读 `docs/releases/v0.6.28.md` 与 `docs/p6-lifecycle-acceptance-2026-12-10.md`。

2026-12-10 此前发布基线为 v0.6.27 测试版：完成 P6-03 全量来源质量，真实 1,046 文件、1,556,492 条记录在 SQLite 与 ClickHouse active 中逐文件内容一致，问题 0。文件内精确重复、非法日期、资产重复日期均为 0；40 条无日期是资产目录，WTI 原油一条非正 close 保留原值并由收益计算排除。独立候选后端 373 项通过、0 项跳过、分支覆盖率 81.66%，前端 83 项、Node 22 生产构建、完整前后端 Docker 构建、干净安装审计 0 漏洞和两套 Compose 配置通过。准确提交 `33488c8b8b6f3ff3b287d2764f39f5f762770969` 的工作流 `48567406226` 五项远端 CI 均已成功。先读 `docs/releases/v0.6.27.md` 与 `docs/p6-source-quality-acceptance-2026-12-10.md`。

2026-12-10 此前发布基线为 v0.6.26 测试版：受限资产账号前端只加载授权资产和序列，隐藏全市场入口，服务端权限策略不变。独立候选后端 363 项通过、1 项跳过、分支覆盖率 81.52%，前端 83 项、Node 22 生产构建、完整前后端 Docker 构建和官方审计 0 漏洞通过。准确业务镜像七组 API／存储检查及真实 Chrome 导出通过，500 行 CSV 与授权 API 序列逐行一致，P6-01／P6-02 已勾选。准确代码提交与标签均为 `36171898af0e66c18e03ede6ce5ec06b55bb2b77`；工作流 `48554130306` 第二次重跑后五项均成功。先读 `docs/releases/v0.6.26.md` 与 `docs/p6-security-acceptance-2026-12-10.md`。

2026-12-10 此前发布基线为 v0.6.25 测试版：修复 Kafka 事务控制记录或中止批次造成的不可见 offset 空洞导致提交停滞的问题，只让尚未处理的更早业务消息形成屏障，乱序业务日期屏障保留，并新增两项回归。独立候选源码完整后端 **356 项通过、1 项跳过，分支覆盖率 81.52%**；当前整个工作区此前的 359 项/81.57% 包含其他未提交改动，不属于本版。P3-04～P3-07 故障、存储、业务服务和背压矩阵均通过，四份背压报告均为 `passed=true`、`failure=null`。Flink 输出业务数据 LAG 最终为 0，原始 broker LAG 保留为 1，因为末端仅为 `COMMIT` 控制记录。分布式升级、备份与回退已在发布后补验通过。先读 `AGENTS.md`、`docs/releases/v0.6.25.md`、`docs/releases/v0.6.24.md` 与 `docs/v0.9.0-candidate-acceptance-checklist.md`；准确提交和远端 CI 以发布说明补记为准。

此前 v0.6.22 新增端到端结果可见延迟工具，完整后端 337 项通过、1 项跳过，覆盖率 81.19%；三资产合成 p50/p95 为 1,094/1,156ms，严格 `<100ms` 未通过。准确提交 `07160335643bffad57556a34f499d32ac26946db` 的工作流 `48340876295` 第一次运行五项远端 CI 均成功，该历史结果不替代本版核验。

此前 v0.6.21 持续吞吐基准的完整后端 330 项通过、1 项跳过，覆盖率 81.19%；三资产合成冒烟持续 14.370 条/秒，目标未通过，P4-03 不勾选。准确提交 `49e4906e2ab0b85ec9f6911d83fc503dd4a58283` 的工作流 `48309770225` 第一次运行五项远端 CI 均成功，该历史结果不替代本版核验。

此前 v0.6.20 修复证据工具测试子进程覆盖率与父 pytest 分支覆盖率合并导致的远端 backend 失败，准确提交 `272c4b54d04464b82740f39b1a0f1f2d5e74d2c6` 的工作流 `48294049511` 第一次运行五项远端 CI 均成功，五个任务标注均为 0；该历史结果不替代本版核验。

此前 v0.6.15 已修复前端 `ws` 高危审计并统一 `5174/18000` 联动预览，准确提交 `3a903948342f91d96d1903a3751dadff2c7c528a` 的工作流 `48077010796` 五项远端 CI 均成功；该历史结果不能替代 v0.6.16 核验。

## 1. 可直接复制给接手模型

```text
你正在接手 MarketLens（2026 年上海科技大学金融科技竞赛）。先读 AGENTS.md、CLAUDE.md、README.md、docs/roadmap.md、docs/release-readiness.md、docs/releases/v0.7.1.md、docs/releases/v0.7.0.md、docs/releases/v0.6.30.md、docs/releases/v0.6.29.md、docs/p6-flink-responsibility-2026-12-13.md、docs/v0.9.0-candidate-acceptance-checklist.md，再运行 git status、git log 和 scripts/check_versions.py 核对实际状态。

当前版本见 docs/releases/v0.7.4.md。此前 v0.7.1 三通道单日含首轮各 21 次，local/Kafka/Flink p95 为 188/469/5531ms，P4-02 未通过，P4-03 未复测。保留最终 Checkpoint、输入位点屏障、Savepoint 和事务输出。本轮停止调参。旧候选 a1b2faf 失败证据保留。v0.7.0 的 fb53abf 已完成 P1/P2/P3 全流程，P3-07 已勾选。若重新冻结候选须绑定新提交并重跑受影响项。

此前发布基线是 v0.6.26 测试版：受限资产账号前端只加载授权资产和序列，隐藏全市场入口，服务端权限策略不变。独立候选后端 363 项通过、1 项跳过、分支覆盖率 81.52%，前端 83 项、Node 22 生产构建、完整前后端 Docker 构建和官方审计 0 漏洞通过。准确业务镜像七组 API／存储检查及真实 Chrome 导出通过，500 行 CSV 与授权 API 序列逐行一致，P6-01／P6-02 已勾选。准确代码提交与标签均为 36171898af0e66c18e03ede6ce5ec06b55bb2b77；工作流 48554130306 第二次运行五项 CI 均成功。

此前发布基线是 v0.6.25 测试版；修复 Kafka 事务控制记录或中止批次造成的不可见 offset 空洞导致提交停滞的问题，只让尚未处理的更早业务消息形成屏障，乱序业务日期屏障保留，并新增两项回归。独立候选源码完整后端 356 项通过、1 项跳过，分支覆盖率 81.52%；当前整个工作区此前的 359 项/81.57% 包含其他未提交改动，不属于本版。P3-04～P3-07 故障、存储、业务服务和背压矩阵均通过；P3-07 四份证据为 backpressure-slow.json、backpressure-lease.json、backpressure-capacity.json、backpressure-backlog.json；Flink 输出业务数据 LAG 最终为 0，原始 broker LAG 为 1，末端仅为 COMMIT 控制记录。分布式升级、备份与回退已在发布后补验通过。准确提交和远端 CI 以 v0.6.25 发布说明补记为准。合成预览身份库为 server/data/dev-preview/auth.db，私有随机凭据为同目录 admin.json，不得读取、输出或提交密码。预览自动登录并跨重启复用账号，显式退出后不立即重新登录；正式部署及 dev:frontend 不注入预览凭据。来源校验随实际前端端口配置，默认 5174/18000。npm run dev 联动合成后端 18000 与前端 5174，npm run dev:frontend 保留真实后端 8000 的开发路径。

此前 v0.6.22 新增端到端结果可见延迟工具，完整后端 337 项通过、1 项跳过，覆盖率 81.19%；三资产合成 p50/p95 1,094/1,156ms，严格 <100ms 未通过。准确提交 07160335643bffad57556a34f499d32ac26946db 的工作流 48340876295 第一次运行五项 CI 均成功，该历史结果不替代本版核验。

此前 v0.6.21 持续吞吐基准的完整后端 330 项通过、1 项跳过，覆盖率 81.19%；合成冒烟持续 14.370 条/秒，完整性通过但性能目标未通过，P4-03 不勾选。准确提交 49e4906e2ab0b85ec9f6911d83fc503dd4a58283 的工作流 48309770225 第一次运行五项 CI 均成功，该历史结果不替代本版核验。

此前 v0.6.13 干净构建修复已发布，准确提交 `5e4f441cb7f10fe3254543f9f42294b4498078e3` 的工作流 `44335294740` 第三次运行五项 CI 均成功；该历史结果不能替代 v0.6.14 远端核验。

此前 v0.6.12 可分享市场研究链接已获固定网站验收并发布。链接恢复筛选但不冻结行情或模型结果，打开后不自动覆盖接收者工作区。准确提交 `5f4d438a8197a50edd200534a6d95523c9d262fa` 的 backend、browser-e2e、flink 成功，frontend 构建失败、containers 跳过，运行 `43881001347`，不能宣称五项通过。

此前 v0.6.11 账号级研究工作区已获固定网站验收并发布，准确提交 `70f0d310ef1ca947459c9e1641641b916a8cd8fb` 的五项远端 CI 均已核验成功，运行 `43868730507`。市场总览可保存筛选、观察列表、选中资产和走势范围；后端 302 项、覆盖率 80.81%，前端 71 项、构建与扩展 E2E 通过。先读 docs/v0.6.11-research-workspace.md。

此前 v0.6.10 页面性能批次已获固定网站验收并发布，准确提交 `eccf62a8f248a2f45465e888803d346bd3938dca` 的五项远端 CI 均已核验成功，运行 `43857217176`。9 个主要页面最终 63/63 样本成功，冷加载整体 p95 957.171ms、热 reload 906.960ms，本范围均通过暂定 <2s；Slow 4G p95 25,266.879ms，仅作参考。先读 docs/v0.6.10-page-performance.md，不得外推为生产构建、公网或全设备性能。

此前 v0.6.9 Redis 热特征批次已获固定网站验收并发布，准确提交 `b5409c95c06f8aeda7703343ba8a94603dd889cd` 的五项远端 CI 均已核验成功，运行 `43843436568`。真实 Redis 8.0.5、合成三资产的 1,000 次生产服务有效命中 p95 0.795ms，本范围通过暂定 <10ms；11 项行为检查通过。先读 docs/v0.6.9-redis-feature-performance.md；不得外推为多节点、真实行情或正式容量验收。

此前 v0.6.8 目录快速路径和统一 40 线程后，五类服务端路由 p95 约 33ms，但客户端新连接 p95 370.721ms、长连接 340.145ms，整体 API <50ms 仍未通过。不要把服务端分段、局部微基准或最后一轮热结果当成整体达标。

继续关闭真实强制缺口，不编造验收、金融效果、团队信息、事件标注或用户反馈。原始赛题数据只读；模型计算特征/状态，确定性规则生成预警，LLM 不参与状态、等级或回放结果。历史回放不是实时流。

每批检查后使用固定 5174/18000 验收，先核实进程归属，E2E 与手动预览不得同时占用。未获用户授权不提交；同一目标整体未奏效时不升版。允许提交时保持用户指定版本，使用中文 Conventional Commits；升版才同步八处版本声明并创建新标签。推送后必须核对准确提交的远端 CI。
```

## 2. 核心关键词

### 项目与模型

- **MarketLens / 上科大金融科技竞赛 / 研究决策支持 / 非自动交易**
- **多资产行情 → 特征 → walk-forward 市场状态 → 确定性预警 → Web / 历史回放**
- **StandardScaler → PCA → KMeans / centroid-alignment-v1 / cluster 局部编号 / regime_id 稳定身份**
- **训练切片排除识别日 / 无未来泄漏 / 完整滚动历史 / 旧回放结果不改写**
- **confidence 是相对距离 / 不是预测正确率 / ARI 不是金融事件准确率**
- **本地直连、Kafka、Flink 共用同一 Python 模型 / Java 不形成第二套金融算法**
- **历史回放不是实时流 / 单节点不是高可用 / 局部结果不是生产 SLA**

### 当前性能基线

- **此前 v0.6.23 预热原型缓存 / 后端 340 通过 1 跳过 81.26% / 合成端到端 p95 1,156→313ms / 首轮冷缓存 1,485ms / 当日模型 p95 250ms / 严格 <100ms 未通过 / P4-02 未关闭**
- **此前 v0.6.22 端到端可见延迟基准 / 后端 337 通过 1 跳过 81.19% / 合成 20 轮 p95 1,156ms / 完整性通过但严格 <100ms 未通过 / P4-02 未关闭**
- **此前 v0.6.21 持续回放吞吐基准 / 后端 330 通过 1 跳过 81.19% / 合成冒烟整体 13.955、持续 14.370 条每秒 / 完整性通过但性能目标未通过 / P4-03 未关闭**
- **此前 v0.6.12 已验收发布 / 远端 frontend 构建失败 / containers 跳过 / 历史结果不改写**
- **目录 data_version 精确 SHA-256 / PRAGMA data_version / 自身导入主动失效 / 外部连接触发重算**
- **非阻塞本地快速路径 / 目录锁竞争回退 / 缓存锁竞争回退 / 未命中回退 / 远程目录回退**
- **版本键仍逐次核对 / 权限先于缓存 / 不缓存账号裁剪结果 / miss 只计一次**
- **SERVER_THREAD_POOL_SIZE / AnyIO + asyncio.to_thread / 有界 40 线程 / readiness 前预热**
- **五类服务端路由 p95 33.368～33.697ms / 客户端整体仍未通过**
- **新连接 p95 423.317→370.721ms / 长连接 338.736→340.145ms / 后者上升**
- **长连接首轮 p95 450.194ms / 冷轮次不排除 / 全部 1,010 请求成功**
- **真实目录微基准平均减少 99.658% / 仅 SQLite 查询 / 不是 HTTP 提升**
- **v0.6.9 已验收发布 / Redis 有效命中 1,000 样本 p95 0.795ms / 合成单节点范围通过**
- **未命中回填 p95 1.244ms / HTTP 单长连接参考 p95 3.292ms / 11 项检查通过**
- **报告绑定生产源码与基准脚本 SHA-256 / 只读 API / 缺失 404 / 过期 409**
- **v0.6.10 已验收发布 / 9 页 63 样本全成功 / 冷 p95 957.171ms / 热 906.960ms**
- **v0.6.11 已验收发布 / 账号级研究工作区 / 后端 302 项 80.81% / 前端 71 项 / 扩展 E2E 通过**
- **v0.6.12 已验收发布 / 版本化研究链接 / 不自动覆盖接收者工作区 / 前端 76 项**
- **此前 v0.6.13 已发布 / 移除 Testing Library exact 参数 / 第三次远端五项 CI 均成功**
- **当前源码页面复测 63/63 / 冷 p95 956.934ms / 热 896.131ms / 不是加速证据**
- **Slow 4G p95 25,266.879ms / 仅参考 / 桌面本机合成环境不等于生产或公网**

### 验收与 Git

- **固定前端 5174 / 后端 18000 / strictPort / 不自动递增 / 不新增预览端口**
- **先检查 LISTENING 和命令行归属 / 只停止本项目且由我们启动的进程**
- **E2E 与手动预览互斥 / 前端直接启动 Vite node 入口并显式传入 web 根目录**
- **用户“继续开发”是前一已汇报批次的初步验收 / 但版本和提交方式以用户最新明确要求为准**
- **同一目标整体未奏效不升版 / 用户可明确要求同版本提交 / 标签不移动**
- **中文文档 / Conventional Commits / 精确暂存本批文件 / 不纳入用户原有修改**
- **升版八处声明 / check_versions.py / 锁文件只改根包两处 / npm ci 干跑**
- **本地通过不等于远端通过 / 核对准确提交的 backend、frontend、browser-e2e、flink、containers**

### 数据与安全

- **原始赛题文件只读 / competition-data、server/config.json、server/data、.env、运行数据库和测试产物不进 Git**
- **密码和密钥只从环境变量或忽略的私有配置注入 / 不进源码、文档、命令、日志、夹具或历史**
- **真实 auth-bootstrap.txt 不提交、不截图、不记录、不复述**
- **close 才进入收益和相关性 / yield 是百分数不是价格 / 不为缺失资产伪造行情**
- **非有限数值传输 null / 不输出非法 JSON NaN / 不用零代替缺失**
- **SQLite 本地目录 / ClickHouse distributed 主读 / Redis 不是事实源 / MySQL 元数据 / MinIO 原始对象**
- **JWT、角色、market/catalog、资产和来源白名单 / 受限账号不能读取全市场聚合结果**

### 下阶段强制缺口

- **P4 的 API、混合读写、持续吞吐、端到端及资源矩阵仍需核验。候选 `fb53abf` 通过 P3-07 不代表性能达标。**
- **Redis 热特征 <10ms / 合成单 Redis 已测并通过 / 真实缓存损坏、TTL 和 Redis 停止已验 / 多进程、多节点与性能仍待复验**
- **真实 Nginx 生产页面和移动端截图已复核 / 冷/热性能、慢 CPU、慢网络和公网仍待复验**
- **干净源码、空卷、恢复、升级回退、故障矩阵和 P3-07 已在 `fb53abf` 通过。新候选须按准确提交复验。**
- **真实金融事件标注、独立复核、episode 回测和误报报告 / 不得自动生成标注**
- **P6-03～P6-05 来源质量、生命周期和文本时间审查已完成 / 未核实文本不得进入核心判断，新输入仍须时间核验与消融**
- **Flink 与 Python 工程职责已冻结 / Java 不另写金融算法 / 竞赛方对混合实现的可追溯认可仍缺，正式版合规继续阻塞**
- **团队信息、竞赛 PDF、MP4 和最终提交回执**

## 3. 常用复核命令

```bash
# 后端完整回归
PYTHONUTF8=1 conda run -n fintech python -m pytest --cov=market_core --cov=server/app --cov-report=term-missing --cov-fail-under=30 server/tests

# 前端测试、构建与固定端口 E2E（执行前确认 5174/18000 没有手动预览）
npm --prefix web test
npm --prefix web run build
npm --prefix web run test:e2e

# 101 独立合成用户真实 HTTP 基准
PYTHONUTF8=1 conda run -n fintech python server/benchmarks/independent_user_performance.py --output server/data/benchmarks/independent-users.json

# 真实目录只读微基准
MARKETLENS_CONFIG="C:/Users/15214/Desktop/project/fintech/server/config.example.json" PYTHONPATH=. PYTHONUTF8=1 conda run -n fintech python server/benchmarks/catalog_version_performance.py

# 隔离真实 Redis 热特征基准（先准备 Redis 16379 并释放 18000）
PYTHONUTF8=1 conda run -n fintech python server/benchmarks/feature_cache_performance.py --output server/data/benchmarks/feature-cache-performance.json

# 真实 Chrome 页面性能（先停止所属 5174/18000 预览）
PYTHONUTF8=1 conda run -n fintech python server/benchmarks/page_performance.py --output server/data/benchmarks/page-performance.json

# 回放输入到结果可见延迟（日期必须是可回放交易日）
PYTHONUTF8=1 conda run -n fintech python server/benchmarks/replay_e2e_latency.py --base-url http://127.0.0.1:18000 --mode local --date 2026-04-30 --runs 20 --inter-run-delay 6.5 --output server/data/benchmarks/replay-e2e-latency.json

# 候选证据：基线准备后逐项执行，最后生成索引
python scripts/candidate_evidence.py run --label versions -- python scripts/check_versions.py
python scripts/candidate_evidence.py index

# 版本与暂存范围
python scripts/check_versions.py
git diff --check
git status --short
```

## 4. 接手后首先停止做的事情

- 不把旧文档中的“当前”数字当作新批复验结果。
- 不把同机、单进程、小样本或合成数据测量外推到公网、生产容量或金融效果。
- 不为获得更高版本号而提交整体未奏效的优化；也不因局部未达标而回滚已经验证正确且有证据的改进。
- 不修改原始赛题文件，不读取或输出真实账号和初始化凭据。
- 不让 LLM 决定状态、预警等级、回放结果或金融事件标签。
- 不移动既有标签，不把上一提交的 CI 成功套用到新提交。
