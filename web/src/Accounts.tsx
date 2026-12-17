import { useEffect, useRef, useState } from 'react'
import { api } from './api'
import { useAuth } from './Auth'
import Icon from './Icon'
import { ErrorMessage } from './ui'
import './identity.css'

type AccountUser = {
  username: string
  role: 'observer' | 'analyst' | 'admin'
  domains: string[]
  assets: string[]
  sources: string[]
  enabled: boolean
}
const scopeList = (value: string) => value.split(',').map(item => item.trim()).filter(Boolean)
const roles = { observer: '观察者', analyst: '分析员', admin: '管理员' }
const domains = { market: '市场分析', catalog: '数据目录' }

function scopeSummary(account: AccountUser) {
  const parts = []
  if (account.domains.includes('market')) parts.push(account.assets.includes('*') ? '全部资产' : account.assets.length + ' 项资产')
  if (account.domains.includes('catalog')) parts.push(account.sources.includes('*') ? '全部来源' : account.sources.length + ' 个来源')
  return parts.join(' / ')
}

export default function Accounts() {
  const { user } = useAuth()
  const [users, setUsers] = useState<AccountUser[] | null>(null)
  const [query, setQuery] = useState('')
  const [editing, setEditing] = useState<AccountUser | null>(null)
  const [created, setCreated] = useState(0)
  const [loadError, setLoadError] = useState(false)
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  const [notice, setNotice] = useState('')
  const editorTitle = useRef<HTMLHeadingElement>(null)

  async function load() {
    setLoadError(false)
    try { setUsers(await api<AccountUser[]>('/api/auth/users')) }
    catch { setLoadError(true) }
  }
  useEffect(() => { void load() }, [])
  useEffect(() => {
    if (editing) editorTitle.current?.focus()
  }, [editing])

  function selectAccount(account: AccountUser | null) {
    setEditing(account)
    setError('')
    setNotice('')
  }

  async function save(payload: object) {
    setBusy(true)
    setError('')
    setNotice('')
    try {
      const path = editing ? `/api/auth/users/${encodeURIComponent(editing.username)}` : '/api/auth/users'
      await api(path, undefined, {
        method: editing ? 'PUT' : 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
      })
      if (!editing) {
        setCreated(count => count + 1)
        setQuery('')
      }
      setEditing(null)
      setNotice(editing ? '已保存修改，该账号的原有登录会话已撤销。' : '账号已创建。')
      await load()
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : '保存失败')
    } finally {
      setBusy(false)
    }
  }

  const results = users?.filter(account => account.username.toLowerCase().includes(query.trim().toLowerCase()))
  return <div className="identity-page">
    <section className="identity-panel">
      <div className="identity-head">
        <h2>已有账号</h2>
        {users && !loadError && <span>共 {users.length} 个 · 已启用 {users.filter(account => account.enabled).length} 个</span>}
        <div className="identity-search">
          <Icon name="search" />
          <input type="search" aria-label="搜索用户名" placeholder="搜索用户名" value={query} onChange={event => setQuery(event.target.value)} />
        </div>
      </div>
      {loadError ? <ErrorMessage message="无法加载用户列表" onRetry={() => void load()} />
        : !results ? <p className="identity-empty" role="status">正在加载账号…</p>
        : !results.length ? <p className="identity-empty" role="status">{query.trim() ? '没有匹配的账号' : '暂无账号'}</p>
        : <div className="identity-directory">
          <table aria-label="账号列表">
            <thead><tr><th>用户名</th><th>角色</th><th>数据范围</th><th>状态</th><th>操作</th></tr></thead>
            <tbody>{results.map(account => <tr key={account.username} className={editing?.username === account.username ? 'is-editing' : ''}>
              <td><strong>{account.username}{account.username === user.username ? '（当前账号）' : ''}</strong></td>
              <td>{roles[account.role]}</td>
              <td>{scopeSummary(account)}</td>
              <td><span className={account.enabled ? 'is-enabled' : 'is-disabled'}>{account.enabled ? '已启用' : '已停用'}</span></td>
              <td><button disabled={busy} aria-label={`编辑 ${account.username}`} onClick={() => selectAccount(account)}>编辑</button></td>
            </tr>)}</tbody>
          </table>
        </div>}
    </section>
    <div className="identity-settings">
      <section className="identity-panel">
        <div className="identity-head">
          <h2 ref={editorTitle} tabIndex={-1}>{editing ? `编辑账号 · ${editing.username}` : '新增账号'}</h2>
          {editing && <button disabled={busy} onClick={() => selectAccount(null)}>取消编辑</button>}
        </div>
        {error && <ErrorMessage message={error} />}
        {notice && <p className="identity-notice" role="status">{notice}</p>}
        <AccountEditor key={editing ? `edit:${editing.username}` : `new:${created}`} account={editing}
          self={editing?.username === user.username} busy={busy} onSave={save} />
      </section>
      <aside className="identity-panel identity-guide">
        <div className="identity-head"><h2>角色与权限</h2></div>
        <dl>
          <dt>观察者</dt><dd>只读查看授权范围内的内容。</dd>
          <dt>分析员</dt><dd>可在授权范围内控制历史回放。</dd>
          <dt>管理员</dt><dd>拥有全部数据权限，可管理账号和预警规则，查看审计与监控。</dd>
        </dl>
        <p>历史回放需要同时开放市场分析和数据目录，并授权全部资产。</p>
      </aside>
    </div>
  </div>
}

type EditorProps = {
  account: AccountUser | null
  self: boolean
  busy: boolean
  onSave: (payload: object) => void
}

function AccountEditor({ account, self, busy, onSave }: EditorProps) {
  const [name, setName] = useState(account?.username ?? '')
  const [role, setRole] = useState<AccountUser['role']>(account?.role ?? 'observer')
  const [selected, setSelected] = useState(account?.domains ?? Object.keys(domains))
  const [assets, setAssets] = useState(account?.assets.join(',') ?? '*')
  const [sources, setSources] = useState(account?.sources.join(',') ?? '*')
  const [enabled, setEnabled] = useState(account?.enabled ?? true)
  const [password, setPassword] = useState('')
  const locked = self || role === 'admin'

  function changeRole(next: AccountUser['role']) {
    setRole(next)
    if (next === 'admin') {
      setSelected(Object.keys(domains))
      setAssets('*')
      setSources('*')
    }
  }

  function submit(event: React.FormEvent) {
    event.preventDefault()
    const settings = { role, domains: selected, assets: scopeList(assets), sources: scopeList(sources) }
    onSave(account
      ? { ...settings, enabled, ...(password ? { password } : {}) }
      : { ...settings, username: name, password })
  }

  return <form className="identity-form" onSubmit={submit}>
    <fieldset disabled={busy}>
      <label>用户名
        <input required value={name} disabled={!!account} maxLength={40} placeholder="3–40 位用户名" onChange={event => setName(event.target.value)} />
      </label>
      <label>{account ? '新密码' : '初始密码'}
        <input aria-label={account ? `${name}新密码` : undefined} type="password" required={!account}
          minLength={12} maxLength={128} autoComplete="new-password" value={password}
          placeholder={account ? '留空则保留原密码' : '至少 12 位'} onChange={event => setPassword(event.target.value)} />
      </label>
      <label>角色
        <select aria-label={account ? `${name}角色` : '新账号角色'} disabled={self} value={role}
          onChange={event => changeRole(event.target.value as AccountUser['role'])}>
          {Object.entries(roles).map(([key, value]) => <option key={key} value={key}>{value}</option>)}
        </select>
      </label>
      <div className="identity-domains" role="group" aria-label="功能权限">
        <span>功能权限</span>
        <div>{Object.entries(domains).map(([key, label]) => <label key={key}>
          <input type="checkbox" disabled={locked} checked={selected.includes(key)}
            onChange={event => setSelected(event.target.checked ? [...selected, key] : selected.filter(domain => domain !== key))} />
          {label}
        </label>)}</div>
      </div>
      <label>资产 ID
        <input aria-label={account ? `${name}资产范围` : undefined} disabled={locked} value={assets} onChange={event => setAssets(event.target.value)} />
      </label>
      <label>来源 ID
        <input aria-label={account ? `${name}来源范围` : undefined} disabled={locked} value={sources} onChange={event => setSources(event.target.value)} />
      </label>
    </fieldset>
    <p>多个 ID 用英文逗号分隔，* 表示全部。</p>
    <div className="identity-actions">
      {account && <label><input type="checkbox" disabled={self || busy} checked={enabled} onChange={event => setEnabled(event.target.checked)} />启用</label>}
      <span>{account ? '保存后该账号需重新登录。' : '初始密码仅在创建时提交。'}</span>
      <button className="identity-submit" disabled={busy} type="submit"><Icon name={account ? 'save' : 'accounts'} />{account ? '保存' : '创建账号'}</button>
    </div>
  </form>
}
