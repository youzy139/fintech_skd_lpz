import { createContext, useContext, useEffect, useRef, useState } from 'react'
import { api } from './api'
import LoginView from './LoginView'

type User = { username: string; role: 'observer' | 'analyst' | 'admin'; domains: string[]; assets: string[]; sources: string[]; expires_at: number | null; can_control_replay: boolean }
const developer: User = { username: 'local-dev', role: 'admin', domains: ['market', 'catalog'], assets: ['*'], sources: ['*'], expires_at: null, can_control_replay: true }
const Context = createContext<{ user: User; enabled: boolean; preview?: boolean; busy?: boolean; logout?: () => Promise<void> }>({ user: developer, enabled: false })
export const useAuth = () => useContext(Context)

function developmentPreviewCredentials() {
  const username = import.meta.env.VITE_DEV_PREVIEW_USERNAME ?? ''
  const password = import.meta.env.VITE_DEV_PREVIEW_PASSWORD ?? ''
  return import.meta.env.VITE_DEV_PREVIEW_AUTO_LOGIN === 'true' && username && password ? { username, password } : null
}

export function AuthBoundary({ children }: { children: React.ReactNode }) {
  const [status, setStatus] = useState<{ enabled: boolean; setup_required: boolean } | null>(null)
  const [user, setUser] = useState<User | null>(null)
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  const [username, setUsername] = useState('')
  const [password, setPassword] = useState('')
  const [code, setCode] = useState('')
  const [attempt, setAttempt] = useState(0)
  const autoLoginAttempted = useRef(false)
  const autoLoginDisabled = useRef(false)
  useEffect(() => {
    let disposed = false
    setError('')
    api<{ enabled: boolean; setup_required: boolean }>('/api/auth/status').then(async result => {
      if (disposed) return
      if (!result.enabled) { setStatus(result); setUser(developer) }
      else if (!result.setup_required) {
        if (developmentPreviewCredentials()) { setStatus(result) }
        else {
          try {
            const current = await api<User>('/api/auth/me')
            if (!disposed) { setStatus(result); setUser(current) }
          } catch {
            if (!disposed) { setError(''); setStatus(result) }
          }
        }
      } else setStatus(result)
    }).catch(() => setError('无法连接身份服务，请刷新重试'))
    const expired = () => { autoLoginAttempted.current = false; setUser(null); setError('登录已失效，请重新登录') }
    window.addEventListener('marketlens:unauthorized', expired)
    return () => { disposed = true; window.removeEventListener('marketlens:unauthorized', expired) }
  }, [attempt])
  useEffect(() => {
    const credentials = developmentPreviewCredentials()
    if (!credentials || autoLoginAttempted.current || autoLoginDisabled.current || user || !status?.enabled || status.setup_required) return
    autoLoginAttempted.current = true
    let disposed = false
    setBusy(true); setError('')
    api<User>('/api/auth/login', undefined, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(credentials) })
      .then(current => { if (!disposed) { setBusy(false); setUser(current); setError('') } })
      .catch(reason => { if (!disposed) { setBusy(false); setError(reason instanceof Error ? `合成预览自动登录失败：${reason.message}` : '合成预览自动登录失败') } })
    return () => { disposed = true }
  }, [status, user])
  useEffect(() => {
    if (!user?.expires_at) return
    const timer = setTimeout(() => { setUser(null); setError('登录已到期，请重新登录') }, Math.max(0, user.expires_at * 1000 - Date.now()))
    return () => clearTimeout(timer)
  }, [user])
  async function submit(event: React.FormEvent) {
    event.preventDefault(); setBusy(true); setError('')
    try {
      const current = await api<User>(status?.setup_required ? '/api/auth/bootstrap' : '/api/auth/login', undefined, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ username, password, ...(status?.setup_required ? { setup_code: code } : {}) }) })
      setPassword(''); setCode(''); setStatus({ enabled: true, setup_required: false }); setUser(current)
    } catch (reason) { setError(reason instanceof Error ? reason.message : '登录失败') }
    finally { setBusy(false) }
  }
  async function logout() {
    autoLoginDisabled.current = true
    autoLoginAttempted.current = true
    setBusy(true)
    try { await api('/api/auth/logout', undefined, { method: 'POST' }); setUser(null); setError('') }
    catch (reason) { setError(reason instanceof Error ? reason.message : '退出失败，请重试') }
    finally { setBusy(false) }
  }
  if (!status) return <main className="boot"><div className="boot-brand">M<span>·</span></div><h1>MarketLens</h1><p role={error ? 'alert' : 'status'}>{error || '正在检查登录状态…'}</p>{error && <button onClick={() => setAttempt(value => value + 1)}>重新连接身份服务</button>}</main>
  if (!user) return <LoginView setup={status.setup_required} busy={busy} error={error}
    username={username} password={password} code={code} setUsername={setUsername}
    setPassword={setPassword} setCode={setCode} onSubmit={submit} />
  return <Context.Provider value={{ user, enabled: status.enabled, preview: !!developmentPreviewCredentials(), busy, logout }}>
    {error && <div className="global-error" role="alert">{error}</div>}
    <div key={user.username}>{children}</div>
  </Context.Provider>
}
