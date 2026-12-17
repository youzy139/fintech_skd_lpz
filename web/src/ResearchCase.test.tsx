import { act, cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import ResearchCase from './ResearchCase'
import type { ResearchCase as Case } from './types'

const user = vi.hoisted(() => ({ domains: ['market', 'catalog'], assets: ['*'] }))
vi.mock('./Auth', () => ({ useAuth: () => ({ user }) }))

const item: Case = {
  case_version: 'research-case-v1', case_id: 'case-test', selection_policy: 'latest_regime_change_else_latest_alert', title: '市场状态切换复核 · 2024-02-01', event_time: '2024-02-01', is_financial_event_label: false,
  feature_changes: [
    { feature: 'volatility', current: .3, previous: .15, delta: .15 },
    { feature: 'momentum', current: -.05, previous: null, delta: null },
    { feature: 'sample_count', current: 20, previous: 25, delta: -5 },
  ],
  replay: { mode: 'local', start_date: '2024-01-31', end_date: '2024-02-01', url: '#/replay?start=2024-01-31&end=2024-02-01&mode=local', description: '只带入日期，由用户决定启动。' },
  conclusion: { observation: '震荡平衡 · C0 → 高波动避险 · C1', statistical_evidence: '规则与模型版本可追溯', validation: '通过真实回放复核', coverage_note: '有效收益资产从 25 个变为 20 个（-5）；不能忽略覆盖变化。', limitations: '不是金融事件标注或买卖建议' },
  evidence: {
    event_time: '2024-02-01', rule: 'REGIME_CHANGE', rule_version: 'rules-test',
    alert: { date: '2024-02-01', rule: 'REGIME_CHANGE', level: 'high', title: '市场状态切换', evidence: '状态切换' },
    state: { date: '2024-02-01', label: '高波动避险 · C1', confidence: .8, model_version: 'model-test', trained_through: '2024-01-31', features: {}, contributions: [] },
    previous_state: { date: '2024-01-31', label: '震荡平衡 · C0', confidence: .7, model_version: 'model-old', trained_through: '2024-01-30', features: {}, contributions: [] },
    history_days: 60, parameters: {}, evidence_links: [],
    context: { cutoff_date: '2024-01-31', status: 'ok', description: '只读取此前公开背景', sources: [{ kind: 'calendar', status: 'ok', total: 1, items: [{ record_id: 'calendar:1', kind: 'calendar', title: '<b>背景</b>', source_path: '日历.xlsx', source_date: '2024-01-31', source_time: '09:30', source_timestamp: null, time_basis: '来源时间' }] }], excluded: [{ kind: 'news', reason: '时间字段未确认' }] },
  },
}

const second = { ...item.evidence.alert, rule: 'HIGH_VOLATILITY', title: '高波动预警', value: .3, threshold: .2 }
const secondCase = {
  ...item,
  evidence: { ...item.evidence, rule: second.rule, alert: second },
  conclusion: { ...item.conclusion, observation: '波动率超过历史分位' },
}
const list = '/api/alerts?limit=100'
const latest = '/api/research/cases/latest'
const selected = '/api/research/cases/HIGH_VOLATILITY/2024-02-01'
const address = '#/case?rule=HIGH_VOLATILITY&date=2024-02-01'
const ok = (body: unknown) => Promise.resolve({ ok: true, json: async () => body } as Response)

describe('ResearchCase', () => {
  beforeEach(() => {
    user.domains = ['market', 'catalog']
    user.assets = ['*']
    window.history.replaceState(null, '', '/#/case')
    vi.stubGlobal('fetch', vi.fn((path: string) => {
      if (path === list) return ok([item.evidence.alert, second])
      if (path === selected) return ok(secondCase)
      if (path === latest) return ok(item)
      throw new Error('未知请求')
    }))
  })
  afterEach(() => { cleanup(); vi.unstubAllGlobals(); window.history.replaceState(null, '', '/') })

  it('links real evidence to a two-day replay without treating HTML as markup', async () => {
    render(<ResearchCase />)
    expect(await screen.findByRole('heading', { name: '特征对照' })).toBeInTheDocument()
    expect(screen.getByText('15.000%')).toBeInTheDocument()
    expect(screen.getByText('-5')).toBeInTheDocument()
    expect(screen.getByText('<b>背景</b>')).toBeInTheDocument()
    expect(screen.queryByText('背景', { selector: 'b' })).toBeNull()
    expect(screen.getByRole('link', { name: '前往历史回放' })).toHaveAttribute('href', '#/replay?start=2024-01-31&end=2024-02-01&mode=local')
    expect(screen.getByText('不是金融事件标注或买卖建议')).toBeInTheDocument()
  })

  it('surfaces a missing case and retries', async () => {
    window.history.replaceState(null, '', address)
    const original = vi.mocked(fetch).getMockImplementation()!
    let failed = true
    vi.mocked(fetch).mockImplementation((...args) => args[0] === selected && failed
      ? Promise.resolve({ ok: false, status: 404, json: async () => ({ detail: '当前规则没有匹配的历史预警' }) } as Response)
      : original(...args))
    render(<ResearchCase />)
    expect(await screen.findByRole('alert')).toHaveTextContent('当前规则没有匹配的历史预警')
    failed = false
    fireEvent.click(screen.getByRole('button', { name: '重新读取预警' }))
    expect(await screen.findByRole('heading', { name: second.title })).toBeInTheDocument()
    expect(fetch).not.toHaveBeenCalledWith(latest, expect.anything())
  })

  it('switches rules on one date and handles back navigation without reloading the list', async () => {
    render(<ResearchCase />)
    await screen.findByRole('heading', { name: item.evidence.alert.title })
    const chooser = screen.getByRole('combobox', { name: '选择预警事件' })
    fireEvent.change(chooser, { target: { value: 'HIGH_VOLATILITY/2024-02-01' } })
    expect(window.location.hash).toBe(address)
    expect(await screen.findByRole('heading', { name: second.title })).toBeVisible()
    expect(screen.getByText('20.000%')).toBeVisible()
    act(() => {
      window.history.replaceState(null, '', '/#/case')
      window.dispatchEvent(new HashChangeEvent('hashchange'))
    })
    expect(await screen.findByRole('heading', { name: item.evidence.alert.title })).toBeVisible()
    expect(chooser).toHaveValue('latest')
    expect(vi.mocked(fetch).mock.calls.filter(([path]) => path === list)).toHaveLength(1)
  })

  it('ignores an older pending response after a new selection', async () => {
    const original = vi.mocked(fetch).getMockImplementation()!
    let resolve!: (response: Response) => void
    vi.mocked(fetch).mockImplementation((...args) => args[0] === latest
      ? new Promise<Response>(done => { resolve = done }) : original(...args))
    render(<ResearchCase />)
    await screen.findByRole('option', { name: '2024-02-01 · 高波动' })
    fireEvent.change(screen.getByLabelText('选择预警事件'), { target: { value: 'HIGH_VOLATILITY/2024-02-01' } })
    await screen.findByRole('heading', { name: second.title })
    await act(async () => resolve(await ok(item)))
    expect(screen.getByRole('heading', { name: second.title })).toBeVisible()
  })

  it('keeps a direct event accessible when the recent list fails and retries the list independently', async () => {
    window.history.replaceState(null, '', address)
    const original = vi.mocked(fetch).getMockImplementation()!
    let failed = true
    vi.mocked(fetch).mockImplementation((...args) => args[0] === list && failed
      ? Promise.reject(new Error('offline')) : original(...args))
    render(<ResearchCase />)
    await screen.findByRole('heading', { name: second.title })
    failed = false
    fireEvent.click(await screen.findByRole('button', { name: '重试预警列表' }))
    await screen.findByRole('option', { name: '2024-02-01 · 状态切换' })
    expect(vi.mocked(fetch).mock.calls.filter(([path]) => path === selected)).toHaveLength(1)
  })

  it('rejects malformed event links without silently loading the latest event', async () => {
    window.history.replaceState(null, '', '#/case?rule=REGIME_CHANGE&date=2024-02-31')
    render(<ResearchCase />)
    expect(screen.getByRole('alert')).toHaveTextContent('预警链接中的日期或规则无效')
    await screen.findByRole('option', { name: '2024-02-01 · 状态切换' })
    expect(fetch).toHaveBeenCalledTimes(1)
  })

  it('retains server-filtered evidence but omits replay for market-only accounts', async () => {
    user.domains = ['market']
    render(<ResearchCase />)
    await screen.findByRole('heading', { name: '特征对照' })
    expect(screen.queryByRole('link', { name: '前往历史回放' })).toBeNull()
    expect(screen.getByText('<b>背景</b>')).toBeVisible()
  })

  it('does not query full-market evidence for restricted accounts', () => {
    user.assets = ['A']
    render(<ResearchCase />)
    expect(screen.getByRole('alert')).toHaveTextContent('全部资产权限')
    expect(fetch).not.toHaveBeenCalled()
  })

  it('discards source records newer than the previous state date', async () => {
    const future = structuredClone(item)
    future.evidence.context!.sources[0].items[0].source_date = item.event_time
    vi.mocked(fetch).mockImplementation(path => ok(path === list ? [] : future))
    render(<ResearchCase />)
    await screen.findByRole('heading', { name: '特征对照' })
    expect(screen.queryByText('<b>背景</b>')).toBeNull()
  })

  it('does not show a mismatched case returned for the requested event', async () => {
    window.history.replaceState(null, '', address)
    vi.mocked(fetch).mockImplementation(path => ok(path === list ? [] : item))
    render(<ResearchCase />)
    await waitFor(() => expect(screen.getByRole('alert')).toHaveTextContent('预警与状态证据不一致'))
    expect(screen.queryByRole('heading', { name: '特征对照' })).toBeNull()
  })
})
