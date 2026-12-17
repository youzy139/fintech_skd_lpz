import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { afterEach, expect, it, vi } from 'vitest'
import Accounts from './Accounts'

vi.mock('./Auth', () => ({ useAuth: () => ({ user: { username: 'admin' } }) }))

afterEach(() => { cleanup(); vi.unstubAllGlobals() })

it('submits explicit asset and source scopes when creating an account', async () => {
  const fetcher = vi.fn((_: string, init?: RequestInit) => Promise.resolve({
    ok: true,
    status: 200,
    headers: new Headers(),
    json: async () => init?.method === 'POST' ? { ok: true } : [],
  }))
  vi.stubGlobal('fetch', fetcher)
  render(<Accounts />)
  fireEvent.change(await screen.findByLabelText('资产 ID'), { target: { value: 'SPX, TEST' } })
  fireEvent.change(screen.getByLabelText('来源 ID'), { target: { value: 'calendar-1' } })
  fireEvent.change(screen.getByLabelText('用户名'), { target: { value: 'researcher' } })
  fireEvent.change(screen.getByLabelText('初始密码'), { target: { value: 'test-only-password-123' } })
  fireEvent.click(screen.getByRole('button', { name: '创建账号' }))

  await waitFor(() => expect(fetcher).toHaveBeenCalledWith('/api/auth/users', expect.objectContaining({ method: 'POST' })))
  const payload = JSON.parse(fetcher.mock.calls.find(([, init]) => init?.method === 'POST')?.[1]?.body as string)
  expect(payload.assets).toEqual(['SPX', 'TEST'])
  expect(payload.sources).toEqual(['calendar-1'])
})

function renderDirectory() {
  const users = [
    { username: 'admin', role: 'admin', domains: ['market', 'catalog'], assets: ['*'], sources: ['*'], enabled: true },
    { username: 'reader', role: 'observer', domains: ['market'], assets: ['SPX'], sources: ['calendar-1'], enabled: true },
  ]
  const fetcher = vi.fn((_: string, init?: RequestInit) => Promise.resolve({
    ok: true, status: 200, headers: new Headers(),
    json: async () => init?.method === 'PUT' ? { ok: true, sessions_revoked: true } : users,
  }))
  vi.stubGlobal('fetch', fetcher)
  render(<Accounts />)
  return fetcher
}

it('filters the directory and submits only the selected user settings without a blank password', async () => {
  const fetcher = renderDirectory()
  await screen.findByText('admin（当前账号）')
  fireEvent.change(screen.getByLabelText('搜索用户名'), { target: { value: ' Read ' } })
  expect(screen.queryByText('admin（当前账号）')).toBeNull()
  expect(screen.getByText('1 项资产')).toBeVisible()
  fireEvent.click(screen.getByRole('button', { name: '编辑 reader' }))
  expect(screen.getByLabelText('reader来源范围')).toHaveValue('calendar-1')
  fireEvent.click(screen.getByLabelText('数据目录'))
  fireEvent.change(screen.getByLabelText('reader角色'), { target: { value: 'analyst' } })
  fireEvent.click(screen.getByLabelText('启用'))
  fireEvent.click(screen.getByRole('button', { name: '保存' }))
  await screen.findByText(/原有登录会话已撤销/)
  const update = fetcher.mock.calls.find(([, init]) => init?.method === 'PUT')
  expect(update?.[0]).toBe('/api/auth/users/reader')
  expect(JSON.parse(update?.[1]?.body as string)).toEqual({
    role: 'analyst', domains: ['market', 'catalog'], assets: ['SPX'], sources: ['calendar-1'], enabled: false,
  })
})

it('keeps the current administrator enabled with full access and discards a cancelled draft', async () => {
  const fetcher = renderDirectory()
  fireEvent.click(await screen.findByRole('button', { name: '编辑 admin' }))
  for (const label of ['admin角色', 'admin资产范围', 'admin来源范围', '市场分析', '数据目录', '启用']) {
    expect(screen.getByLabelText(label)).toBeDisabled()
  }
  expect(screen.getByLabelText('admin新密码')).toBeEnabled()
  fireEvent.change(screen.getByLabelText('admin新密码'), { target: { value: 'unsaved-draft' } })
  fireEvent.click(screen.getByRole('button', { name: '取消编辑' }))
  expect(screen.getByLabelText('初始密码')).toHaveValue('')
  expect(screen.getByLabelText('用户名')).toHaveValue('')
  expect(fetcher).toHaveBeenCalledTimes(1)
})

it('requires unrestricted scopes for an administrator without leaking draft settings to a different account', async () => {
  renderDirectory()
  fireEvent.click(await screen.findByRole('button', { name: '编辑 reader' }))
  fireEvent.change(screen.getByLabelText('reader角色'), { target: { value: 'admin' } })
  for (const label of ['reader资产范围', 'reader来源范围']) {
    expect(screen.getByLabelText(label)).toHaveValue('*')
    expect(screen.getByLabelText(label)).toBeDisabled()
  }
  for (const label of ['市场分析', '数据目录']) {
    expect(screen.getByLabelText(label)).toBeChecked()
    expect(screen.getByLabelText(label)).toBeDisabled()
  }
  fireEvent.click(screen.getByRole('button', { name: '编辑 admin' }))
  fireEvent.click(screen.getByRole('button', { name: '编辑 reader' }))
  expect(screen.getByLabelText('reader角色')).toHaveValue('observer')
  expect(screen.getByLabelText('reader资产范围')).toHaveValue('SPX')
})
