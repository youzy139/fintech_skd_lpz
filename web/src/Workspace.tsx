import { version } from '../package.json'
import { useEffect, useRef, useState } from 'react'
import Brand from './Brand'
import Icon from './Icon'
import { useAuth } from './Auth'
import { allowedPages, pages, type Page } from './navigation'
import { scrollExactlyToTop } from './motion'

const roles = { observer: '观察者', analyst: '分析员', admin: '管理员' }
const primary: Page[] = ['home', 'overview', 'alerts', 'replay', 'data']
const research: Page[] = ['overview', 'regimes', 'features', 'evaluation']
const risk: Page[] = ['alerts', 'case']

export function UserMenu() {
  const { user, enabled, preview, busy, logout } = useAuth()
  const [expanded, setExpanded] = useState(false)
  const parent = useRef<HTMLDivElement>(null)
  const toggle = useRef<HTMLButtonElement>(null)
  useEffect(() => {
    if (!expanded) return
    const close = (event: PointerEvent) => {
      if (!parent.current?.contains(event.target as Node)) setExpanded(false)
    }
    const escape = (event: KeyboardEvent) => {
      if (event.key === 'Escape') { setExpanded(false); toggle.current?.focus() }
    }
    window.addEventListener('pointerdown', close)
    window.addEventListener('keydown', escape)
    return () => { window.removeEventListener('pointerdown', close); window.removeEventListener('keydown', escape) }
  }, [expanded])
  return <div className="user-access" ref={parent} onBlur={event => {
    if (!event.currentTarget.contains(event.relatedTarget)) setExpanded(false)
  }}>
    <button className="user-toggle" aria-expanded={expanded} aria-label="用户菜单" ref={toggle} onClick={() => setExpanded(!expanded)}>
      <span>{user.username.slice(0, 1).toUpperCase()}</span><b>{user.username}</b><Icon name="down" />
    </button>
    {expanded && <div className="user-popover">
      <strong>{user.username}</strong><small>{roles[user.role]} · {preview ? '合成预览 · 自动登录' : enabled ? '历史数据研究' : '未启用认证'}</small>
      {user.role === 'admin' && <button onClick={() => { setExpanded(false); window.location.hash = '/accounts' }}><Icon name="accounts" />管理中心</button>}
      {enabled && <button disabled={busy} onClick={() => void logout?.()}><Icon name="logout" />退出登录</button>}
    </div>}
  </div>
}

export default function Workspace({ page, onNavigate, children }: {
  page: Page; onNavigate: (page: Page) => void; children: React.ReactNode
}) {
  const { user, preview, enabled } = useAuth()
  const [menu, setMenu] = useState(false)
  const [showBackToTop, setShowBackToTop] = useState(false)
  const current = pages.find(item => item[0] === page)!
  const allowed = allowedPages(user.domains, user.role, user.assets)
  const inResearch = research.includes(page)
  const inAdmin = current[4] === 'system'
  useEffect(() => {
    const onScroll = () => setShowBackToTop(window.scrollY > 420)
    window.addEventListener('scroll', onScroll, { passive: true }); onScroll()
    return () => window.removeEventListener('scroll', onScroll)
  }, [])
  useEffect(() => {
    setMenu(false)
    const close = (event: KeyboardEvent) => { if (event.key === 'Escape') setMenu(false) }
    window.addEventListener('keydown', close)
    return () => window.removeEventListener('keydown', close)
  }, [page])
  const item = (id: Page, mode: 'top' | 'mobile' | 'research' | 'admin') => {
    if (!allowed.includes(id)) return null
    const [, label, icon] = pages.find(entry => entry[0] === id)!
    const group = mode === 'top' && id === 'overview'
    const activeGroup = group && inResearch || mode === 'top' && id === 'alerts' && page === 'case'
    const title = group ? '研究工作区' : mode === 'research' && id === 'alerts' ? '预警列表' : label
    return <button key={id} aria-current={page === id ? 'page' : activeGroup ? 'location' : undefined}
      onClick={() => { setMenu(false); onNavigate(id) }}>
      {(mode === 'mobile' || mode === 'admin') && <Icon name={icon} />}{title}
    </button>
  }
  return <div className="terminal">
    <a className="skip-link" href="#workspace-content" onClick={event => { event.preventDefault(); document.getElementById('workspace-content')?.focus() }}>跳转到主要内容</a>
    <header className="terminal-top"><div className="terminal-width">
      <button className="nav-toggle" aria-label={menu ? '收起导航' : '打开导航'} aria-expanded={menu} onClick={() => setMenu(!menu)}><Icon name={menu ? 'close' : 'menu'} /></button>
      <a className="brand-link" href={`#/${allowed[0]}`} onClick={() => setMenu(false)}><Brand /></a>
      <nav className="primary-links" aria-label="主导航">{primary.map(id => item(id, 'top'))}</nav>
      <span className="terminal-env"><Icon name="time" />{preview ? '合成预览' : enabled ? '历史行情' : '本地开发 · 未启用认证'}</span>
      <UserMenu />
    </div></header>
    {menu && <div className="mobile-layer">
      <button className="mobile-shade" aria-label="关闭导航" onClick={() => setMenu(false)} />
      <nav className="drawer-links" aria-label="移动导航">
        {primary.filter(id => id !== 'overview').map(id => item(id, 'mobile'))}
        {allowed.includes('overview') && <h2>研究工作区</h2>}
        {research.map(id => item(id, 'mobile'))}
      </nav>
    </div>}
    {inResearch && <div className="research-bar"><nav className="terminal-width" aria-label="研究工作区">{research.map(id => item(id, 'research'))}</nav></div>}
    {risk.includes(page) && <div className="research-bar alert-bar"><nav className="terminal-width" aria-label="预警中心">{risk.map(id => item(id, 'research'))}</nav></div>}
    <div className={`terminal-width terminal-body${inAdmin ? ' with-admin' : ''}`}>
      {inAdmin && <nav className="admin-links" aria-label="系统管理"><h2>管理中心</h2>
        {pages.filter(entry => entry[4] === 'system').map(([id]) => item(id, 'admin'))}
      </nav>}
      <main id="workspace-content" tabIndex={-1} className={`view-${page}`}>
        {page !== 'home' && <h1 className="view-heading">{current[1]}</h1>}
        {children}
      </main>
    </div>
    <footer className="terminal-width terminal-foot"><span>MarketLens · v{version}</span><span>历史数据仅供研究，不构成投资建议</span></footer>
    <button className={`back-to-top ${showBackToTop ? 'visible' : ''}`} aria-label="回到顶部" onClick={scrollExactlyToTop}><Icon name="arrow" /></button>
  </div>
}
