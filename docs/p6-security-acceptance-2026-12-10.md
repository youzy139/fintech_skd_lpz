# P6 权限、安全与部署验收

日期：2026-12-10。本文记录 P6-01／P6-02 开发预检及 `v0.6.26` 准确源码和镜像最终复验，不表示 `v0.9.0` 候选或 `v1.0.0` 正式版已经通过。早期 API／存储预检运行在 `v0.6.24` 隔离镜像；最终复验已在独立 `0.6.26` 源码完整构建的业务镜像上完成。

## 1. 本批修复

- 新增 `server/benchmarks/security_acceptance.py`：在真实 Nginx 主入口和 data／feature／alert 三业务服务上执行权限矩阵、真实 Redis／ClickHouse、回放与 WebSocket 检查；密码和会话只从私有环境读取，报告序列化前执行敏感信息自检。
- 新增 7 项验收驱动单元测试，覆盖生产缓存键同口径、证据来源提取、敏感信息脱敏、错误响应不泄露正文、Cookie 属性、响应头读取及登录 `Retry-After` 有界退避。
- 真实浏览器发现：受限资产账号虽然被服务端正确禁止读取全市场聚合，但前端仍同时请求状态、预警等聚合接口，导致授权资产走势与 CSV 导出也无法使用。
- 修复后，资产受限账号只请求授权资产、研究工作区和资产序列；只显示市场总览与数据中心，隐藏全市场状态、特征、预警、回放和首页聚合入口。服务端权限与拒绝策略不变。
- README 和阶段 E 部署文档补充 HTTPS 终止、`AUTH_COOKIE_SECURE=true`、完整 HTTPS Origin／CORS、内部端口及单节点公网安全边界。

## 2. 真实 API、存储与回放预检

隔离项目为 `marketlens-v0624-a576476`，使用真实 Nginx、三个业务服务、Redis 和 ClickHouse。七组检查全部通过：

| 检查 | 实测结果 |
| --- | --- |
| 角色矩阵 | observer 只读、analyst 回放功能域、admin 管理能力通过 |
| 功能域与 GraphQL | market／catalog 隔离及 GraphQL 字段鉴权通过 |
| 资产与来源白名单 | 未授权资产／来源及全市场聚合被拒绝；导出输入使用受限资产序列 |
| 三业务服务直连 | 未认证请求被拒绝，白名单、背景证据与管理员系统接口权限通过 |
| 真实存储与共享缓存 | ClickHouse active 为 1,046 文件、1,556,492 条记录，与 API 一致；Redis 全量缓存 40 项、受限响应 1 项，受限结果未写回共享缓存 |
| 回放与 WebSocket | 分析员完成 `2026-04-30` 一日 local 回放；观察者收到快照，资产／功能域受限连接均以 4403 拒绝 |
| Cookie、Origin 与缓存头 | 非法 Origin 被拒绝；认证响应为 `Cache-Control: no-store`；Secure 属性与当前 HTTP 环境配置一致 |

七个临时账号均已禁用，禁用后的会话撤销检查通过；保留一个已完成的一日回放，不删除原始数据或既有会话。脱敏报告位于被 Git 忽略的 `server/data/candidate-v0.9.0/evidence/security-acceptance-precheck-v0.6.24.json`。

首次容器路径转换错误、验收驱动把资产列表当作响应对象、一次 HTTP 429 登录限流均保留为驱动修正历史；最终通过不删除这些记录，也不把它们包装成业务缺陷。登录重试只按 `Retry-After` 有界退避，没有关闭限流。

## 3. 敏感信息与部署复核

| 项目 | 当前结论与边界 |
| --- | --- |
| 私有配置 | 指定私钥、AWS／GitHub／OpenAI 格式密钥扫描无命中；这是指定模式扫描，不是全面秘密审计 |
| SQL | SQLite 用户值参数化；ClickHouse 使用参数绑定及代码内标识符／整数边界；本范围不是完整 SQL 安全认证 |
| Cookie 与 Origin | 本机 HTTP 下 `Secure=false` 为既定配置；HTTPS 部署必须设 `AUTH_COOKIE_SECURE=true` 并配置实际 HTTPS Origin |
| 请求日志 | 记录路由模板、状态、耗时和请求 ID，不记录查询正文或敏感配置 |
| 进程用户 | backend UID 10001、frontend 为非特权用户，MinIO／Flink／Kafka 使用各自非 root 配置；ClickHouse 有 root 启动父进程，Redis 服务进程为 root，MySQL 使用 UID 999。不得宣称全部容器非 root |
| 依赖 | 本次前端官方 registry 审计为 0 个漏洞；不等于 Python、基础镜像或完整供应链审计 |
| 公网边界 | 单节点 Compose 尚无 OAuth2/OIDC、MFA、密钥轮换和高可用，只暴露受信 HTTPS 入口，不能描述为公网生产安全系统 |

## 4. 自动化回归（开发预检）

- 后端完整工作区：366 项通过、1 项跳过，分支统计总体覆盖率 81.57%，高于 30% 门槛；包含工作区其他未提交改动，只作为当前工作区结果。
- 前端：20 个测试文件、83 项测试通过，其中新增受限账号导航和只加载授权资产／序列两项回归。
- 本机 Node 24 的 Vite 构建仍在 esbuild 临时文件清理阶段报 `Access is denied`，与既有工具链问题一致，不能记为通过。
- 独立 Node 22.14.0 Windows 运行时已完成严格 TypeScript 编译和 Vite 生产构建：652 个模块，2.68 秒；随后静态 Nginx 镜像构建及候选前端健康检查通过。完整 `web/Dockerfile` 的两次干净 `npm ci` 分别因下载超时和 npm 自身 `Exit handler never called` 失败，不能宣称完整 Docker 源码构建通过；最终发布仍须在准确源码上复跑。
- 前端官方依赖审计：0 个漏洞。

## 5. 真实浏览器导出预检

修复后的前端已在固定 5174 入口通过真实 Chrome 复验：临时 observer 只能读取 `SPX.GI`，市场总览和资产图表正常显示，下载文件名为 `SPX.GI-500.csv`；文件含 UTF-8 BOM 和 500 行数据，每一行均与该账号可访问的 API 序列一致，页面脚本错误为 0。临时账号已禁用，禁用后的会话撤销检查通过。报告为 `security-browser-export-precheck-v0.6.24.json`，其中明确记录后端为 0.6.24、前端为工作区修复预检，不是最终发布镜像。

首次旧前端 30 秒等待资产图表超时属于本批发现并修复的真实问题，失败证据另存为 `security-browser-export-old-frontend-failure-v0.6.24.json`，未计为导出通过。

## 6. v0.6.26 准确源码与镜像最终复验

独立候选源码只包含本批改动和版本／发布文档，最终结果为：后端 363 项通过、1 项跳过，分支覆盖率 81.52%；前端 20 文件／83 项通过；Node 22 的 652 模块生产构建、完整前后端 Docker 源码构建和官方 registry 审计 0 漏洞通过。首次前端测试的系统临时目录 `EPERM` 通过改用工作区临时目录解决；首次审计的镜像站 404 通过改用官方 registry 解决，均未修改业务代码。

主后端、data／feature／alert 和前端实际运行 `0.6.26` 镜像，健康接口为 distributed、39 个资产、3,340 个状态日。七组 API／存储检查再次全部通过：ClickHouse active 与 API 均为 1,046 文件、1,556,492 条记录；Redis 全量缓存 40 项、受限响应 1 项，裁剪结果未回写；一日 local 回放、WebSocket 4403、Cookie／Origin／no-store 均通过，七个临时账号禁用和会话撤销有效。报告为 `security-acceptance-v0.6.26.json`。

最终 Chrome 报告 `security-browser-export-v0.6.26.json` 明确记录后端和前端环境均为 `0.6.26`；`SPX.GI-500.csv` 的 500 行与授权 API 序列逐行一致，SHA-256 仍为 `2780cbbf2a6ba56bd216a67d564fafef4b947e1ef1690baafc3b7d5a25024a52`，页面错误 0，临时账号禁用和会话撤销通过。因此 P6-01／P6-02 已在清单勾选。本次没有重建未改动的 Kafka／Flink 基础设施，不外推为完整空卷验收。

## 7. 尚未关闭

- 准确代码提交与标签均为 `36171898af0e66c18e03ede6ce5ec06b55bb2b77`；工作流 `48554130306` 第一次 flink 因 Maven Central HTTP 429 失败，仅重跑失败任务后第二次五项均成功，整体 `completed/success`。
- P6-03 全量来源质量、P6-04 生命周期、P6-05 文本时间和 P6-06 Flink 职责确认仍按清单推进。
- 性能、金融效果、真实事件标注、PDF 与视频不在本批范围；不启动烧机，不恢复性能微调。
