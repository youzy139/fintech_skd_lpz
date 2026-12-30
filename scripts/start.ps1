[CmdletBinding()]
param([switch]$NoBuild)

$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

function New-RandomSecret([int]$byteCount = 32) {
    $bytes = New-Object byte[] $byteCount
    $generator = [System.Security.Cryptography.RandomNumberGenerator]::Create()
    try { $generator.GetBytes($bytes) } finally { $generator.Dispose() }
    [Convert]::ToBase64String($bytes).TrimEnd('=').Replace('+', '-').Replace('/', '_')
}

$required = @(
    'MYSQL_ROOT_PASSWORD', 'MYSQL_PASSWORD', 'CLICKHOUSE_PASSWORD',
    'MINIO_ACCESS_KEY', 'MINIO_SECRET_KEY', 'REDIS_PASSWORD'
)

if (-not (Test-Path '.env')) {
    if (-not (Test-Path '.env.example')) { Write-Error '缺少 .env.example，无法生成本地配置。'; exit 1 }
    $text = [System.IO.File]::ReadAllText((Join-Path $root '.env.example'), [System.Text.Encoding]::UTF8)
    $values = @{
        MYSQL_ROOT_PASSWORD = New-RandomSecret
        MYSQL_PASSWORD = New-RandomSecret
        CLICKHOUSE_PASSWORD = New-RandomSecret
        MINIO_ACCESS_KEY = New-RandomSecret 24
        MINIO_SECRET_KEY = New-RandomSecret
        REDIS_PASSWORD = New-RandomSecret
    }
    foreach ($key in $values.Keys) {
        $pattern = '(?m)^' + [regex]::Escape($key) + '=.*$'
        $line = $key + '=' + $values[$key]
        $text = if ([regex]::IsMatch($text, $pattern)) { [regex]::Replace($text, $pattern, $line) } else { $text.TrimEnd() + "`n" + $line + "`n" }
    }
    [System.IO.File]::WriteAllText((Join-Path $root '.env'), $text, [System.Text.UTF8Encoding]::new($false))
    Write-Host '已生成 .env：使用随机本地密钥，文件被 Git 忽略。'
}

$envText = [System.IO.File]::ReadAllText((Join-Path $root '.env'), [System.Text.Encoding]::UTF8)
foreach ($key in $required) {
    if ($envText -notmatch ('(?m)^' + [regex]::Escape($key) + '=.+$')) {
        Write-Error ".env 中 $key 为空。请补齐该值，或删除 .env 后重新运行本脚本生成随机本地密钥。"
        exit 1
    }
}

if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    Write-Error '未找到 docker 命令，请先安装并启动 Docker Desktop。'
    exit 1
}
& docker compose version *> $null
if ($LASTEXITCODE -ne 0) {
    Write-Error '当前 Docker 不支持 docker compose，请升级到 Docker Compose v2。'
    exit 1
}

$dataRoot = if ($env:COMPETITION_DATA_ROOT) { $env:COMPETITION_DATA_ROOT } else { Join-Path $root 'competition-data' }
if (-not (Test-Path -LiteralPath $dataRoot -PathType Container)) {
    Write-Error "未找到官方数据目录：$dataRoot。请将赛事数据放在项目根目录，或设置 COMPETITION_DATA_ROOT 指向数据目录。"
    exit 1
}

$pythonArgs = @()
$python = if ($env:MARKETLENS_PYTHON) {
    $env:MARKETLENS_PYTHON
} elseif (Get-Command python -ErrorAction SilentlyContinue) {
    'python'
} elseif (Get-Command py -ErrorAction SilentlyContinue) {
    $pythonArgs += '-3'
    'py'
} else {
    $null
}
if (-not $python) {
    Write-Error '需要 Python 3 在宿主机生成研究摘要的短文件名副本（Docker Desktop 无法直接读取超长中文文件名）。可设置 MARKETLENS_PYTHON 指向可用的 Python。'
    exit 1
}
$researchSource = Join-Path $dataRoot '全球资金信息摘要\上科大版本摘要'
$researchOutput = Join-Path $root 'server\data\container-sources\research'
& $python @pythonArgs (Join-Path $root 'scripts\prepare_research.py') --source $researchSource --output $researchOutput
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
Write-Host '研究摘要短文件名副本已在宿主机准备；原始数据保持只读。'

$compose = @('compose', 'up', '-d')
if (-not $NoBuild) { $compose += '--build' }
Write-Host '首次启动会导入官方数据并生成模型快照，可能需要十几分钟；原始数据只读挂载，不进入镜像。'
& docker @compose
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

Write-Host 'MarketLens 已启动（首次初始化可能在后台继续）：http://127.0.0.1:5173'
Write-Host '首次访问需要创建首位管理员。查看进度：docker compose logs -f bootstrap backend frontend'
