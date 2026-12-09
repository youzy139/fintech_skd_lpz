# GitHub Actions Node.js 24 升级专项（2026-12-08）

## 范围与状态

当前软件版本为 `v0.6.16`，本批是 2026-12-09 按用户“继续开发”初步验收并整理发布的 CI 兼容性修复；不包含在此前已经完成五项绿色 CI 的 `v0.6.15` 标签中。准确代码提交为 `86490f9ed5353c0ffb4c19ff79ad28957fd3887d`，`v0.6.16` 标签已推送并指向同一代码提交，对应工作流为 `48227157755`；最终运行结论和标注已按 GitHub API 核验，结果见下文。

`v0.6.15` 工作流 `48077010796` 的实际标注已对 `actions/checkout@v4`、`actions/setup-node@v4`、`actions/setup-python@v5` 和 `actions/setup-java@v4` 报出 Node.js 20 弃用警告；flink 任务还单独提示 setup-java v4 已弃用。`upload-artifact@v4` 只在失败时执行，本次成功运行没有触发它，但同属旧运行时，因此一并升级。本批检查工作流中的全部官方 JavaScript Actions，避免只消除部分警告而遗留其他 Node 20 引用。只修改 `.github/workflows/ci.yml` 的动作主版本，不改变触发条件、权限、并发、任务依赖、构建命令或项目实际使用的 Node.js 22 / Python 3.12 / Java 17 环境。

## 官方定义核对与修改

2026-12-08 直接读取各动作对应主版本的官方 `action.yml`，确认 `runs.using` 均为 `node24`：

| 动作 | 原引用 | 当前工作区引用 | 官方定义 |
| --- | --- | --- | --- |
| Checkout | `actions/checkout@v4` | `actions/checkout@v6` | <https://raw.githubusercontent.com/actions/checkout/v6/action.yml> |
| Setup Node.js | `actions/setup-node@v4` | `actions/setup-node@v6` | <https://raw.githubusercontent.com/actions/setup-node/v6/action.yml> |
| Setup Python | `actions/setup-python@v5` | `actions/setup-python@v6` | <https://raw.githubusercontent.com/actions/setup-python/v6/action.yml> |
| Setup Java | `actions/setup-java@v4` | `actions/setup-java@v5` | <https://raw.githubusercontent.com/actions/setup-java/v5/action.yml> |
| Upload Artifact | `actions/upload-artifact@v4` | `actions/upload-artifact@v6` | <https://raw.githubusercontent.com/actions/upload-artifact/v6/action.yml> |

`setup-node@v6` 的 npm 自动缓存行为变化不影响本工作区的既有显式配置：两处仍保留 `cache: npm` 和 `cache-dependency-path: web/package-lock.json`，`node-version` 仍为 `22`。未使用 `always-auth`，也未增加强制 Node 24 或允许不安全旧运行时的环境变量。

GitHub 官方弃用说明见 <https://github.blog/changelog/2025-09-19-deprecation-of-node-20-on-github-actions-runners/>。动作运行时与项目构建使用的 Node 版本是两件事，本次没有把前端项目改为 Node 24。

## 本地验证与远端边界

- `.github/workflows/ci.yml` 已使用 PyYAML 成功解析，`git diff --check` 通过；八处 `0.6.16` 版本声明、默认及 Flink Compose 配置均通过。
- 差异仅包含上述 11 处动作引用：checkout 5 处、setup-node 2 处、setup-python 2 处、setup-java 1 处、upload-artifact 1 处。
- 2026-12-09 独立 Node 22.14.0 容器完成干净安装、完整审计 0 漏洞、19 文件/76 项测试和 651 模块生产构建；固定 `5174/18000` Chrome E2E 1 项通过，真实 Chrome 页面 200 且后端健康接口报告 `0.6.16`。临时预览已停止。
- 这些结果不能替代 GitHub-hosted runner 的实际动作兼容性验证。`v0.6.15` 准确提交 `3a903948342f91d96d1903a3751dadff2c7c528a` 的工作流 `48077010796` 五项 CI 成功属于升级前历史。
- 2026-12-09 已通过 GitHub API 按准确提交 `86490f9ed5353c0ffb4c19ff79ad28957fd3887d` 核验工作流 `48227157755`：backend、frontend、browser-e2e、flink、containers 五项均 `completed/success`。
- 已分别读取五个任务的 check-run annotations，数量全部为 **0**；升级前的 Node.js 20 和 setup-java v4 弃用警告均不再出现，P0-05 因此关闭。原始查询结果保存在被 Git 忽略的 `server/data/ci-v0.6.16-jobs.json` 与 `server/data/ci-v0.6.16-annotations.json`。
