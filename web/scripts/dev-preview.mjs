import { spawn } from 'node:child_process'
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs'
import { randomBytes } from 'node:crypto'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

const root = fileURLToPath(new URL('../../', import.meta.url))
const webRoot = path.join(root, 'web')
const serverScript = path.join(root, 'server', 'benchmarks', 'e2e_server.py')
const viteScript = path.join(webRoot, 'node_modules', 'vite', 'bin', 'vite.js')
const previewRoot = path.join(root, 'server', 'data', 'dev-preview')
const authDatabase = path.join(previewRoot, 'auth.db')
const adminCredentials = path.join(previewRoot, 'admin.json')
const forwardedArgs = process.argv.slice(2)
const isWindows = process.platform === 'win32'
const pythonName = isWindows ? 'python.exe' : 'python'
const backendPort = process.env.MARKETLENS_PREVIEW_BACKEND_PORT || '18000'
const apiTarget = `http://127.0.0.1:${backendPort}`

function forwardedOption(name, fallback) {
  for (let index = forwardedArgs.length - 1; index >= 0; index -= 1) {
    const argument = forwardedArgs[index]
    if (argument === name) return forwardedArgs[index + 1] || fallback
    if (argument.startsWith(`${name}=`)) return argument.slice(name.length + 1)
  }
  return fallback
}

const frontendPort = forwardedOption('--port', '5174')
if (!/^\d+$/.test(frontendPort) || Number(frontendPort) < 1 || Number(frontendPort) > 65535) {
  throw new Error(`无效的预览前端端口：${frontendPort}`)
}

function preparePreviewIdentity() {
  mkdirSync(previewRoot, { recursive: true })
  if (!existsSync(adminCredentials) && existsSync(authDatabase)) {
    throw new Error('合成预览身份文件不完整；请仅检查 server/data/dev-preview，不要覆盖正式身份库')
  }
  if (!existsSync(adminCredentials)) {
    const credentials = { username: 'preview-admin', password: randomBytes(24).toString('base64url') }
    writeFileSync(adminCredentials, JSON.stringify(credentials), { encoding: 'utf8', mode: 0o600, flag: 'wx' })
  }
  const credentials = JSON.parse(readFileSync(adminCredentials, 'utf8'))
  if (credentials.username !== 'preview-admin' || typeof credentials.password !== 'string' || credentials.password.length < 12) {
    throw new Error('合成预览凭据格式无效；不会重置已有账号')
  }
  return credentials
}

function pythonLaunch() {
  const candidates = [
    process.env.MARKETLENS_PYTHON,
    process.env.CONDA_PREFIX && path.join(process.env.CONDA_PREFIX, pythonName),
    isWindows && 'C:/ProgramData/miniconda3/envs/fintech/python.exe',
    isWindows && process.env.USERPROFILE && path.join(process.env.USERPROFILE, 'miniconda3', 'envs', 'fintech', pythonName),
    isWindows && process.env.USERPROFILE && path.join(process.env.USERPROFILE, 'anaconda3', 'envs', 'fintech', pythonName),
  ].filter(Boolean)
  const executable = candidates.find((candidate) => existsSync(candidate))
  if (executable) return { command: executable, args: [serverScript] }
  if (process.env.CI) return { command: 'python', args: [serverScript] }
  return { command: isWindows ? 'conda.exe' : 'conda', args: ['run', '-n', 'fintech', 'python', serverScript] }
}

let backend
let frontend
let stopping = false

function terminate(child) {
  if (!child || child.exitCode !== null || child.signalCode) return Promise.resolve()
  return new Promise((resolve) => {
    const timer = setTimeout(resolve, 5000)
    child.once('exit', () => {
      clearTimeout(timer)
      resolve()
    })
    if (isWindows) {
      const killer = spawn('taskkill', ['/pid', String(child.pid), '/T', '/F'], { stdio: 'ignore', windowsHide: true })
      killer.once('error', () => child.kill())
    } else {
      child.kill('SIGTERM')
    }
  })
}

async function stop(exitCode = 0) {
  if (stopping) return
  stopping = true
  await Promise.all([terminate(frontend), terminate(backend)])
  process.exit(exitCode)
}

function observe(child, name) {
  child.once('error', (error) => {
    console.error(`[dev-preview] ${name} 启动失败：${error.message}`)
    void stop(1)
  })
  child.once('exit', (code, signal) => {
    if (stopping) return
    console.error(`[dev-preview] ${name} 已退出（code=${code}, signal=${signal}），正在清理另一进程。`)
    void stop(code || 1)
  })
}

async function waitForBackend() {
  const deadline = Date.now() + 180_000
  while (Date.now() < deadline) {
    if (backend.exitCode !== null || backend.signalCode) throw new Error('合成后端在就绪前退出')
    try {
      const response = await fetch(`${apiTarget}/api/health/ready`, { signal: AbortSignal.timeout(1500) })
      if (response.ok) return
    } catch {
      // 后端初始化期间继续等待，最终由明确超时失败。
    }
    await new Promise((resolve) => setTimeout(resolve, 500))
  }
  throw new Error(`等待合成后端 ${backendPort} 就绪超时`)
}

for (const signal of ['SIGINT', 'SIGTERM', 'SIGHUP']) {
  process.once(signal, () => void stop(0))
}

try {
  const credentials = preparePreviewIdentity()
  const launch = pythonLaunch()
  backend = spawn(
    launch.command,
    [...launch.args, '--auth-database', authDatabase, '--admin-credentials', adminCredentials, '--port', backendPort, '--frontend-port', frontendPort],
    { cwd: root, stdio: 'inherit', windowsHide: true },
  )
  observe(backend, '合成后端')
  await waitForBackend()
  frontend = spawn(
    process.execPath,
    [viteScript, '.', '--host', '127.0.0.1', '--port', '5174', '--strictPort', ...forwardedArgs],
    {
      cwd: webRoot,
      env: {
        ...process.env,
        VITE_API_TARGET: apiTarget,
        VITE_DEV_PREVIEW_AUTO_LOGIN: 'true',
        VITE_DEV_PREVIEW_USERNAME: credentials.username,
        VITE_DEV_PREVIEW_PASSWORD: credentials.password,
      },
      stdio: 'inherit',
      windowsHide: true,
    },
  )
  observe(frontend, '前端')
} catch (error) {
  console.error(`[dev-preview] ${error.message}`)
  await stop(1)
}
