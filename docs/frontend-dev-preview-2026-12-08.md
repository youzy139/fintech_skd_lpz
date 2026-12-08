# 前端开发预览与固定端口修复（2026-12-08）

## 范围与结论

本批已作为 `v0.6.15` 测试版整理升版、提交和推送。此前 Kimi 预览只启动 Vite，页面因没有对应后端而显示“无法连接身份服务”。本次将完整合成测试预览统一为前端 `5174`、后端 `18000`，不改变生产 Nginx 容器入口、真实后端默认地址、业务 API、模型、规则或回放结果。

## 启动方式

在仓库根目录执行：

```bash
npm --prefix web run dev
```

`web/scripts/dev-preview.mjs` 会：

1. 启动 `server/benchmarks/e2e_server.py`，使用独立合成数据和临时身份库，不读取正式赛题数据或账号。
2. 等待 `http://127.0.0.1:18000/api/health/ready` 就绪，最长 180 秒。
3. 通过 Node 直接启动 Vite，默认监听 `127.0.0.1:5174` 并启用严格端口，代理目标固定为 `http://127.0.0.1:18000`。
4. 将命令行中的 `--host`、`--port` 等参数放在默认参数之后，允许 Kimi 等调用方覆盖监听地址和端口。
5. 收到退出信号或任一子进程退出时，清理本次启动的前后端子进程。

需要连接本地真实后端 `8000` 时，保留原有只启动前端的方式：

```bash
npm --prefix web run dev:frontend
```

该方式同样默认使用 `5174`，可通过 `VITE_API_TARGET` 指定真实后端。两种开发方式和 E2E 不得同时占用固定端口。

## 实际验证

- `node --check web/scripts/dev-preview.mjs` 通过。
- 默认 `npm --prefix web run dev`：`18000` readiness 与 `5174` 页面均返回 HTTP 200；内置浏览器实际显示 MarketLens 首页及“创建首位管理员”表单，不再出现“无法连接身份服务”。未读取、输出或使用任何真实初始化凭据。
- 显式 `npm --prefix web run dev -- --host localhost --port 5174 --strictPort`：前端与后端均返回 HTTP 200，前端实际监听 `localhost` 对应的 IPv6 回环地址，内置浏览器再次确认管理员表单出现，证明 CLI 参数透传有效。
- Node 22.14.0 Alpine 独立验证镜像依次完成 `npm ci`、完整 `npm audit --audit-level=high --registry=https://registry.npmjs.org`、Vitest 和生产构建；审计为 `found 0 vulnerabilities`。
- Vitest：19 个测试文件、76 项测试全部通过。
- TypeScript/Vite：651 个模块完成转换，生产构建成功；最大图表共享包约 480.07 kB。
- 固定端口 Chrome E2E：1 项完整流程通过，用时 41.9 秒；覆盖管理员初始化、主要页面、证据和真实两日回放。
- 两轮手动预览均通过任务停止清理，E2E 使用独立临时服务并自行退出；最终复核确认 `5174/18000` 无监听。未结束归属 Kimi 的既有 `7100` 预览进程。

## 保留边界

- 合成预览只用于页面与流程验收，不代表真实赛题数据、生产身份库或完整 Compose 环境已经启动。
- 当前结果不证明 Kimi 既有 `7100` 进程已经自动加载新脚本；重新打开交付预览卡片时，由 Kimi 按项目根目录启动当前 `npm run dev`。
- 本批准确提交 `3a903948342f91d96d1903a3751dadff2c7c528a` 的工作流 `48077010796` 五项 CI 均已核验成功；旧提交 `fac6a07c683462bed3014d2f7d6ebcae7675607e` 的远端工作流 `48054303109` 保持 frontend 失败、containers 跳过的历史结论。
- 本批不重跑后端完整测试、空卷全量导入、分布式故障、性能或金融效果验收；既有历史结论不能替代后续候选版复验。
