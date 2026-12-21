# 隔离基准的 Nginx 收帧时钟

只在新建的私有基准中替换 gateway 镜像，A、B 同时使用。原始配置、Nginx 版本、编译参数、用户和入口不变。不要装入正式站点或开放宿主端口。

在全新空目录中放入本目录的 Dockerfile 和 p4_clock.h，以及从 [Nginx 官网](https://nginx.org/download/nginx-1.27.4.tar.gz) 取得的 nginx-1.27.4.tar.gz。构建时校验归档 SHA-256。

```sh
docker build -t ml-rt26-nginx-clock:1.27.4 .
```

只对升级后的 /ingest/ 和 /lane/0～7/ingest/ 连接取证。接收方向在 Nginx 的 recv 成功返回后采集 CLOCK_MONOTONIC。以完整二进制帧的末字节为界，同一次读取完成的多帧共用时间戳。时钟包含内核到 Nginx 被调度读取的等待，不能当成数据包抵达网卡的时间。只在同一 Linux VM、共享单调时钟的驱动与网关之间比较。

每个连接结束后导出容器内的 `/tmp/p4-<run>-<connection>.clock`。每行是累计二进制帧字节和纳秒时钟。计入掩码和帧头，跳过控制帧、掩码值及负载内容。仅支持当前未压缩、单帧、带掩码且不超过 16 MiB 的二进制输入。恢复时每个连接独立核对。使用 `list(arrival_times(path, payload_sizes))` 完整消费归档中该连接的 frame_bytes。缺失、多出、错位、时钟倒退或超出发送与 Python 收帧区间均应排除整组归因。写文件和解码帧头有少量开销，两组必须使用同一构建。
