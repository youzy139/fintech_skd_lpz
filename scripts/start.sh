#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

random_secret() {
    if command -v openssl >/dev/null 2>&1; then
        openssl rand -base64 32 | tr '+/' '-_' | tr -d '=\n'
    elif command -v python3 >/dev/null 2>&1; then
        python3 -c 'import base64,secrets; print(base64.urlsafe_b64encode(secrets.token_bytes(32)).decode().rstrip("="))'
    else
        echo "缺少 openssl 或 python3，无法生成本地随机密钥。" >&2
        return 1
    fi
}

required=(MYSQL_ROOT_PASSWORD MYSQL_PASSWORD CLICKHOUSE_PASSWORD MINIO_ACCESS_KEY MINIO_SECRET_KEY REDIS_PASSWORD)

if [[ ! -f .env ]]; then
    [[ -f .env.example ]] || { echo "缺少 .env.example，无法生成本地配置。" >&2; exit 1; }
    cp .env.example .env
    for key in "${required[@]}"; do
        value="$(random_secret)"
        if grep -q "^${key}=" .env; then
            sed -i.bak "s|^${key}=.*|${key}=${value}|" .env
            rm -f .env.bak
        else
            printf '%s=%s\n' "$key" "$value" >> .env
        fi
    done
    chmod 600 .env 2>/dev/null || true
    echo "已生成 .env：使用随机本地密钥，文件被 Git 忽略。"
fi

for key in "${required[@]}"; do
    if ! grep -Eq "^${key}=.+" .env; then
        echo ".env 中 ${key} 为空。请补齐该值，或删除 .env 后重新运行本脚本生成随机本地密钥。" >&2
        exit 1
    fi
done

command -v docker >/dev/null 2>&1 || { echo "未找到 docker 命令，请先安装并启动 Docker Desktop。" >&2; exit 1; }
docker compose version >/dev/null 2>&1 || { echo "当前 Docker 不支持 docker compose，请升级到 Docker Compose v2。" >&2; exit 1; }

data_root="${COMPETITION_DATA_ROOT:-$ROOT/competition-data}"
if [[ ! -d "$data_root" ]]; then
    echo "未找到官方数据目录：$data_root。请将赛事数据放在项目根目录，或设置 COMPETITION_DATA_ROOT 指向数据目录。" >&2
    exit 1
fi

if command -v python3 >/dev/null 2>&1; then
    python_bin=python3
elif command -v python >/dev/null 2>&1; then
    python_bin=python
else
    echo "需要 Python 3 在宿主机生成研究摘要的短文件名副本（Docker Desktop 无法直接读取超长中文文件名）。" >&2
    exit 1
fi
research_source="$data_root/全球资金信息摘要/上科大版本摘要"
research_output="$ROOT/server/data/container-sources/research"
"$python_bin" "$ROOT/scripts/prepare_research.py" --source "$research_source" --output "$research_output"
if [[ $? -ne 0 ]]; then
    exit 1
fi
echo "研究摘要短文件名副本已在宿主机准备；原始数据保持只读。"

args=(compose up -d)
if [[ "${MARKETLENS_NO_BUILD:-0}" != "1" ]]; then
    args+=(--build)
fi
echo "首次启动会导入官方数据并生成模型快照，可能需要十几分钟；原始数据只读挂载，不进入镜像。"
docker "${args[@]}"

echo "MarketLens 已启动（首次初始化可能在后台继续）：http://127.0.0.1:5173"
echo "首次访问需要创建首位管理员。查看进度：docker compose logs -f bootstrap backend frontend"
