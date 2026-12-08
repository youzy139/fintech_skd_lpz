# 前端 ws 高危审计修复验收（2026-12-08）

## 范围与结论

本批已作为 `v0.6.15` 测试版整理升版、提交和推送，属于前端测试依赖修复，不改变运行时业务代码、API、模型、规则、回放结果或页面文案。

`GHSA-37g9-w4hg-h9qr` 影响 `ws >=8.0.0,<8.23.0`，表现为恶意对端通过 Ping 帧促使自动 Pong 响应无界缓冲，最终可能造成内存耗尽。官方修复版本为 `8.23.0`；当前锁文件原来固定 `8.22.0`。公告见 <https://github.com/advisories/GHSA-37g9-w4hg-h9qr>。

现有 `jsdom@26.0.0` 声明 `ws: ^8.18.0`，可以直接接纳修复版本，无须升级 Vitest/jsdom，也无须添加 `overrides`。执行定向 `npm update ws --package-lock-only` 后，锁文件选择 `ws 8.23.1`。该定向更新本身未改变 `web/package.json`；在后续升版前，`web/package-lock.json` 的依赖部分仅修改 `ws` 的版本、下载地址和完整性摘要三行。

## 验证

- 宿主机按锁文件重新执行 `npm ci` 成功，安装时完整审计为 0 个漏洞。
- 使用独立 `node:22.14.0-alpine` 镜像，从干净依赖层依次执行 `npm ci`、`npm audit --audit-level=high --registry=https://registry.npmjs.org`、`npm test` 和 `npm run build`，全部通过。
- Node 22 完整审计结果：`found 0 vulnerabilities`；不是用 `--omit=dev` 替代完整审计。
- Vitest：19 个测试文件、76 项测试全部通过，Vitest 仍为 `4.1.12`，jsdom 仍为 `26.0.0`。
- TypeScript/Vite 生产构建通过，651 个模块完成转换；最大图表共享包约 480.07 kB，无新增 500 kB 体积提示。
- 固定 `5174/18000` Chrome E2E：1 项完整流程通过，覆盖管理员初始化、主要页面、证据和真实两日回放。首次启动仅因当前终端缺少 Conda PATH 而未启动；使用既有 `C:/ProgramData/miniconda3/Scripts/conda.exe` 补齐本次命令路径后通过，没有修改 Playwright 配置。
- 固定合成预览已实际在内置浏览器打开，页面标题为“MarketLens · 市场状态监控”，首页和首位管理员表单正常渲染；复核后临时前后端均已停止，不保留后台预览进程。

Node 22 验证使用被 Git 忽略的 `server/data/node22-frontend-verify.Dockerfile`，镜像标签为 `marketlens-node22-frontend-verify:local`。该验证镜像不是正式发布镜像，也不代表远端 CI 已执行。

## 保留边界

- 本批准确提交 `3a903948342f91d96d1903a3751dadff2c7c528a` 的工作流 `48077010796` 五项 CI 均已核验成功；工作流 `48054303109` 只属于旧提交 `fac6a07c683462bed3014d2f7d6ebcae7675607e`，其 frontend 审计失败和 containers 跳过不被本次结果改写。
- 只有后续准确提交的五项远端 CI 全部成功，才能把 `P0-04` 标为通过。
- 本批没有升级 `actions/checkout` 或 `actions/setup-node`，Node.js 20 Actions 弃用警告仍由 `P0-05` 单独评估。
- 这次修复只关闭当前已知 ws 审计阻断，不替代候选版完整回归、空卷、升级回退、性能、模型效果和竞赛材料验收。
