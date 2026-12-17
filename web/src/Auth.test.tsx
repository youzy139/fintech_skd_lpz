import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { AuthBoundary, useAuth } from './Auth'

import { UserMenu } from './Workspace'

function Protected() {
  const { user } = useAuth()
  return <><UserMenu /><p>{user.username} · {user.can_control_replay ? '可控制回放' : '只读回放'}</p></>
}

afterEach(() => { cleanup(); vi.unstubAllGlobals(); vi.unstubAllEnvs() })

describe('authentication', () => {
  it('recovers an unavailable identity service without reloading the page', async () => {
    const fetcher = vi.fn().mockRejectedValueOnce(new Error('offline')).mockResolvedValue({ ok: true, json: async () => ({ enabled: false, setup_required: false }) })
    vi.stubGlobal('fetch', fetcher)
    render(<AuthBoundary><Protected /></AuthBoundary>)
    fireEvent.click(await screen.findByRole('button', { name: '重新连接身份服务' }))
    await screen.findByText('local-dev · 可控制回放')
    expect(fetcher).toHaveBeenCalledTimes(2)
  })

  it('requires login, keeps credentials out of storage and clears protected content on logout', async () => {
    vi.stubGlobal('fetch', vi.fn((path: string) => Promise.resolve({ ok: path !== '/api/auth/me', status: path === '/api/auth/me' ? 401 : 200, json: async () => path === '/api/auth/status' ? { enabled: true, setup_required: false } : path === '/api/auth/login' ? { username: 'reader', role: 'observer', domains: ['market', 'catalog'], expires_at: null, can_control_replay: false } : {} })))
    render(<AuthBoundary><Protected /></AuthBoundary>)
    await screen.findByRole('heading', { name: '登录市场工作台' })
    expect(screen.queryByText(/只读回放/)).toBeNull()
    expect(screen.queryByRole('alert')).toBeNull()
    fireEvent.change(screen.getByLabelText('用户名'), { target: { value: 'reader' } })
    fireEvent.change(screen.getByLabelText('密码'), { target: { value: 'test-password-123' } })
    fireEvent.click(screen.getByRole('button', { name: '登录' }))
    await screen.findByText('reader · 只读回放')
    fireEvent.click(screen.getByRole('button', { name: '用户菜单' }))
    expect(localStorage.length).toBe(0)
    expect(sessionStorage.length).toBe(0)
    expect(screen.queryByRole('button', { name: '管理中心' })).toBeNull()
    fireEvent.click(screen.getByRole('button', { name: '退出登录' }))
    await screen.findByRole('heading', { name: '登录市场工作台' })
    expect(screen.queryByText(/只读回放/)).toBeNull()
  })

  it('shows bootstrap without default credentials and posts the one-time code', async () => {
    const fetcher = vi.fn((path: string) => Promise.resolve({ ok: true, json: async () => path === '/api/auth/status' ? { enabled: true, setup_required: true } : { username: 'owner', role: 'admin', domains: ['market', 'catalog'], expires_at: null, can_control_replay: true } }))
    vi.stubGlobal('fetch', fetcher)
    render(<AuthBoundary><Protected /></AuthBoundary>)
    await screen.findByRole('heading', { name: '创建首位管理员' })
    expect(screen.getByLabelText('用户名')).toHaveValue('')
    fireEvent.change(screen.getByLabelText('初始化凭据'), { target: { value: 'test-only-bootstrap' } })
    fireEvent.change(screen.getByLabelText('用户名'), { target: { value: 'owner' } })
    fireEvent.change(screen.getByLabelText('密码'), { target: { value: 'test-password-123' } })
    fireEvent.click(screen.getByRole('button', { name: '创建并进入' }))
    await screen.findByText('owner · 可控制回放')
    fireEvent.click(screen.getByRole('button', { name: '用户菜单' }))
    expect(fetcher).toHaveBeenCalledWith('/api/auth/bootstrap', expect.objectContaining({ method: 'POST', body: JSON.stringify({ username: 'owner', password: 'test-password-123', setup_code: 'test-only-bootstrap' }) }))
    expect(screen.getByRole('button', { name: '管理中心' })).toBeInTheDocument()
  })

  it('automatically enters the isolated preview and stays logged out after an explicit logout', async () => {
    vi.stubEnv('VITE_DEV_PREVIEW_AUTO_LOGIN', 'true')
    vi.stubEnv('VITE_DEV_PREVIEW_USERNAME', 'preview-admin')
    vi.stubEnv('VITE_DEV_PREVIEW_PASSWORD', 'preview-only-password-123')
    const fetcher = vi.fn((path: string) => Promise.resolve({
      ok: path !== '/api/auth/me',
      status: path === '/api/auth/me' ? 401 : 200,
      json: async () => path === '/api/auth/status'
        ? { enabled: true, setup_required: false }
        : path === '/api/auth/login'
          ? { username: 'preview-admin', role: 'admin', domains: ['market', 'catalog'], expires_at: null, can_control_replay: true }
          : path === '/api/auth/me' ? { detail: '未认证' } : { ok: true },
    }))
    vi.stubGlobal('fetch', fetcher)
    render(<AuthBoundary><Protected /></AuthBoundary>)
    await screen.findByText('preview-admin · 可控制回放')
    fireEvent.click(screen.getByRole('button', { name: '用户菜单' }))
    expect(screen.getByText(/合成预览 · 自动登录/)).toBeInTheDocument()
    expect(fetcher).toHaveBeenCalledWith('/api/auth/login', expect.objectContaining({ method: 'POST', body: JSON.stringify({ username: 'preview-admin', password: 'preview-only-password-123' }) }))
    expect(fetcher.mock.calls.filter(([path]) => path === '/api/auth/bootstrap')).toHaveLength(0)
    await waitFor(() => expect(screen.getByRole('button', { name: '退出登录' })).toBeEnabled())
    fireEvent.click(screen.getByRole('button', { name: '退出登录' }))
    await screen.findByRole('heading', { name: '登录市场工作台' })
    expect(fetcher.mock.calls.filter(([path]) => path === '/api/auth/login')).toHaveLength(1)
    expect(screen.queryByText('preview-admin · 可控制回放')).toBeNull()
  })

  it('uses the dedicated preview login without probing the current user first', async () => {
    vi.stubEnv('VITE_DEV_PREVIEW_AUTO_LOGIN', 'true')
    vi.stubEnv('VITE_DEV_PREVIEW_USERNAME', 'preview-admin')
    vi.stubEnv('VITE_DEV_PREVIEW_PASSWORD', 'preview-only-password-123')
    const fetcher = vi.fn((path: string) => Promise.resolve({
      ok: true,
      json: async () => path === '/api/auth/status'
        ? { enabled: true, setup_required: false }
        : { username: 'preview-admin', role: 'admin', domains: ['market', 'catalog'], expires_at: null, can_control_replay: true },
    }))
    vi.stubGlobal('fetch', fetcher)
    render(<AuthBoundary><Protected /></AuthBoundary>)
    await screen.findByText('preview-admin · 可控制回放')
    fireEvent.click(screen.getByRole('button', { name: '用户菜单' }))
    await waitFor(() => expect(screen.getByRole('button', { name: '退出登录' })).toBeEnabled())
    expect(fetcher.mock.calls.filter(([path]) => path === '/api/auth/login')).toHaveLength(1)
    expect(fetcher.mock.calls.filter(([path]) => path === '/api/auth/me')).toHaveLength(0)
  })

  it('unmounts protected data when the session is revoked', async () => {
    vi.stubGlobal('fetch', vi.fn((path: string) => Promise.resolve({ ok: true, json: async () => path === '/api/auth/status' ? { enabled: true, setup_required: false } : { username: 'reader', role: 'observer', domains: ['market', 'catalog'], expires_at: null, can_control_replay: false } })))
    render(<AuthBoundary><Protected /></AuthBoundary>)
    await screen.findByText('reader · 只读回放')
    fireEvent.click(screen.getByRole('button', { name: '用户菜单' }))
    window.dispatchEvent(new Event('marketlens:unauthorized'))
    await waitFor(() => expect(screen.queryByText('reader · 只读回放')).toBeNull())
    expect(screen.getByRole('heading', { name: '登录市场工作台' })).toBeInTheDocument()
  })
})
