# 默认 Compose 一键启动复验（v0.7.23，2026-12-21）

## 范围

在全新 Compose 项目 `ml-compose-0723` 和全新命名卷上，对当前默认 `docker-compose.yaml` 执行：

```bash
GOPROXY=https://goproxy.cn,direct docker compose -p ml-compose-0723 up -d --build --wait
```

使用只读挂载的赛题原始数据与项目已有 `server/data/container-sources/research` 长文件名副本；不读取、打印或记录任何密码、Token 或身份库内容。本轮没有对任何既有项目执行 `down -v`，复验后执行普通 `down` 停止容器并保留新项目卷。

## 失败与重试

- 首次执行（未设置 `GOPROXY`）在构建 `minio` 镜像时失败：`go install github.com/minio/minio@RELEASE.2025-09-07T16-13-09Z` 访问 `proxy.golang.org` 被拒绝（`connection refused`），ClickHouse 镜像下载同时被取消；此时尚未创建任何业务容器。原始日志保留在 `server/data/tmp/default-compose-v0723.log`。
- 检查 `goproxy.cn` 可用后，仅通过环境变量 `GOPROXY=https://goproxy.cn,direct` 重试，不改变 Dockerfile、固定依赖版本或校验和。重试日志在 `server/data/tmp/default-compose-v0723-retry.log`。

## 通过结果

- 重试命令退出码 0；`docker compose ps` 显示 `bootstrap` 正常退出（exit 0），MySQL、ClickHouse、Redis、Kafka、MinIO、data-service、feature-service、alert-service、backend、frontend 均 `healthy`；TaskManager 属于可选 `compose.flink.yaml` 编排，本轮默认栈未启用（此前真实三通道证据与可选 Flink 编排保留）。
- 本地导入与模型快照：**新导入 1,046 个文件、跳过 0、失败 0、耗时 766.8 秒**（原始格式 766.824 秒）。
- 在线增量发布：`selected=1046, published=1046, skipped=0, objects_verified=1046, records=1556492`；市场特征 20,040、状态日 3,340、预警视图 1,102。
- HTTP 核对：`http://127.0.0.1:5173/`（Nginx 前端）200、`http://127.0.0.1:5173/api/health/ready`（Nginx→后端）200、`http://127.0.0.1:8000/api/health/ready` 200。
- 复验结束后已执行 `docker compose -p ml-compose-0723 down`，保留 `ml-compose-0723` 项目命名卷以便后续检查，未执行 `down -v`。

## 边界

本轮验证的是默认 Compose 在全新项目/全新卷上的构建、全量导入、发布、各服务 readiness 和 HTTP 入口；未在本轮再次执行真实数据三通道历史回放、升级回退、故障矩阵、101 用户 Nginx 并发或登录页面人工复核。已有 `docs/clean-compose-acceptance-2026-12-06.md`、`docs/releases/v0.7.23.md` 和 `docs/v0.7.0` 系列记录不能替代这些专项；本地通过不等于公网生产可用。
