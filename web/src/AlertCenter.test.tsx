import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { afterEach, expect, it, vi } from 'vitest'
import AlertCenter from './AlertCenter'
import { emptyAlertEpisodes, type AlertEpisodeCollection } from './types'

const settings = { volatility_quantile: 0.9, correlation_quantile: 0.9, minimum_history: 60, regime_change_enabled: true }
const version = { version: 'rules-old', settings, created_at: '2026-01-01', created_by: 'admin', active: true }
const alert = { date: '2024-03-01', rule: 'HIGH_VOLATILITY', level: 'high' as const, title: '市场波动率异常', evidence: '波动率超过阈值', value: 0.8, threshold: 0.1, rule_version: 'rules-old' }
const regimeAlert = { date: '2024-03-02', rule: 'REGIME_CHANGE', level: 'info' as const, title: '市场状态切换', evidence: '震荡 → 高波动', rule_version: 'rules-old' }
const state = { date: '2024-03-01', label: '高波动', confidence: 0.8, model_version: 'model-test', trained_through: '2024-02-28', features: { volatility: 0.8 }, contributions: [] }

function collection(episodes: AlertEpisodeCollection['episodes']): AlertEpisodeCollection {
  return {
    ...emptyAlertEpisodes, raw_alert_count: episodes.reduce((sum, item) => sum + item.alert_count, 0), episode_count: episodes.length,
    episodes_by_level: {
      high: episodes.filter(item => item.level === 'high').length, medium: episodes.filter(item => item.level === 'medium').length,
      info: episodes.filter(item => item.level === 'info').length,
    }, episodes,
  }
}

afterEach(() => { cleanup(); vi.unstubAllGlobals() })

it('shows rule versions, alert evidence and saves a new deterministic version', async () => {
  const onChanged = vi.fn()
  const fetcher = vi.fn((path: string, options?: RequestInit) => {
    if (path === '/api/alert-rules' && options?.method === 'PUT') return Promise.resolve({ ok: true, json: async () => ({ ...version, version: 'rules-new' }) })
    if (path === '/api/alert-rules') return Promise.resolve({ ok: true, json: async () => ({ active: version, versions: [version] }) })
    if (path === '/api/alerts/HIGH_VOLATILITY/2024-03-01') return Promise.resolve({ ok: true, json: async () => ({ event_time: alert.date, rule: alert.rule, rule_version: 'rules-old', alert, state, previous_state: null, history_days: 60, parameters: settings, evidence_links: [{ type: 'market_state', url: '/api/regimes?start=2024-03-01&end=2024-03-01' }], context: { cutoff_date: '2024-02-29', status: 'ok', description: '只读取前一状态日公开背景', sources: [{ kind: 'calendar', status: 'ok', total: 1, items: [{ record_id: 'calendar:1', kind: 'calendar', title: '此前公开的经济事件', source_path: '日历数据.xlsx', source_date: '2024-02-29', source_time: '09:30', source_timestamp: '2024-02-29T09:30', time_basis: '经济日历 OccurDate 与 OccurTime' }] }], excluded: [{ kind: 'news', reason: '时间字段未确认' }] } }) })
    return Promise.resolve({ ok: false, status: 404, json: async () => ({ error: { message: 'not found' } }) })
  })
  vi.stubGlobal('fetch', fetcher)
  const data = collection([{
    episode_id: 'HIGH_VOLATILITY:2024-03-01', rule: 'HIGH_VOLATILITY', start_date: alert.date, end_date: alert.date,
    start_index: 0, end_index: 0, alert_count: 1, level: 'high', title: alert.title, first_alert: alert, latest_alert: alert, alerts: [alert],
  }])
  render(<AlertCenter episodes={data} onChanged={onChanged} />)
  await screen.findByDisplayValue('rules-old · admin · 当前')
  expect(screen.getByRole('heading', { name: '预警 episode' })).toBeInTheDocument()
  expect(screen.getByText(/由 1 条逐日预警按同规则连续状态日合并/)).toBeInTheDocument()
  expect(screen.getByRole('link', { name: '复盘' })).toHaveAttribute('href', '#/case?rule=HIGH_VOLATILITY&date=2024-03-01')
  const trigger = screen.getByRole('button', { name: '查看证据' })
  fireEvent.click(trigger)
  expect(screen.getByRole('dialog', { name: /市场波动率异常/ })).toBeInTheDocument()
  expect(screen.getByRole('status')).toHaveTextContent('正在加载证据')
  expect(document.body.style.overflow).toBe('hidden')
  expect(await screen.findByText('model-test')).toBeInTheDocument()
  expect(screen.getByText('此前公开的经济事件')).toBeInTheDocument()
  expect(screen.getByText(/2024-02-29 09:30/)).toBeInTheDocument()
  expect(screen.getByText(/截至前一状态日的公开背景/)).toBeInTheDocument()
  expect(screen.getByRole('link', { name: '查看当日原始状态 API' })).toHaveAttribute('href', '/api/regimes?start=2024-03-01&end=2024-03-01')
  fireEvent.keyDown(document, { key: 'Escape' })
  expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
  expect(document.body.style.overflow).toBe('')
  expect(trigger).toHaveFocus()
  fireEvent.change(screen.getByLabelText('波动率历史分位'), { target: { value: '95' } })
  fireEvent.click(screen.getByRole('button', { name: '保存并启用新版本' }))
  await waitFor(() => expect(onChanged).toHaveBeenCalled())
  const update = fetcher.mock.calls.find(([path, options]) => path === '/api/alert-rules' && (options as RequestInit | undefined)?.method === 'PUT')
  expect(JSON.parse(String(update?.[1]?.body))).toMatchObject({ volatility_quantile: 0.95 })
})

it('filters and expands alert episodes without removing daily evidence', async () => {
  vi.stubGlobal('fetch', vi.fn((path: string) => Promise.resolve(path === '/api/alert-rules'
    ? { ok: true, json: async () => ({ active: version, versions: [version] }) }
    : { ok: false, status: 404, json: async () => ({ error: { message: 'not found' } }) })))
  const first = { ...alert, date: '2024-03-02', evidence: '第一天' }
  const second = { ...alert, date: '2024-03-03', evidence: '第二天' }
  const third = { ...alert, date: '2024-03-04', evidence: '第三天' }
  const data = collection([
    {
      episode_id: 'REGIME_CHANGE:2024-03-05', rule: 'REGIME_CHANGE', start_date: '2024-03-05', end_date: '2024-03-05',
      start_index: 3, end_index: 3, alert_count: 1, level: 'info', title: regimeAlert.title, first_alert: regimeAlert, latest_alert: regimeAlert, alerts: [regimeAlert],
    },
    {
      episode_id: 'HIGH_VOLATILITY:2024-03-02', rule: 'HIGH_VOLATILITY', start_date: '2024-03-02', end_date: '2024-03-04',
      start_index: 0, end_index: 2, alert_count: 3, level: 'high', title: alert.title, first_alert: first, latest_alert: third, alerts: [first, second, third],
    },
  ])
  render(<AlertCenter episodes={data} onChanged={vi.fn()} />)
  await screen.findByDisplayValue('rules-old · admin · 当前')
  expect(screen.getByText(/由 4 条逐日预警/)).toBeInTheDocument()
  expect(screen.getByText(/中级别 0 · 状态提示 1/)).toBeInTheDocument()
  fireEvent.change(screen.getByLabelText('预警级别'), { target: { value: 'info' } })
  expect(screen.getByText('市场状态切换')).toBeInTheDocument()
  expect(screen.queryByText('市场波动率异常')).not.toBeInTheDocument()
  expect(screen.getByText(/状态切换只是状态提示/)).toBeInTheDocument()
  fireEvent.change(screen.getByLabelText('预警级别'), { target: { value: 'high' } })
  const expand = screen.getByRole('button', { name: '查看 3 日' })
  expect(expand).toHaveAttribute('aria-expanded', 'false')
  expect(expand).toHaveAttribute('aria-controls', 'episode-details-0')
  expect(screen.getByRole('button', { name: '查看证据' })).toBeInTheDocument()
  expect(screen.queryByRole('button', { name: /展开逐日|收起逐日/ })).not.toBeInTheDocument()
  fireEvent.click(expand)
  expect(expand).toHaveAttribute('aria-expanded', 'true')
  expect(screen.getAllByText('市场波动率异常')).toHaveLength(4)
  expect(screen.getAllByText('第三天').length).toBeGreaterThan(1)
  expect(screen.getByRole('button', { name: '收起记录' })).toBeInTheDocument()
})

it('paginates a long episode list with page numbers and selectable page sizes', async () => {
  vi.stubGlobal('fetch', vi.fn((path: string) => Promise.resolve(path === '/api/alert-rules'
    ? { ok: true, json: async () => ({ active: version, versions: [version] }) }
    : { ok: false, status: 404, json: async () => ({ error: { message: 'not found' } }) })))
  const episodes = Array.from({ length: 101 }, (_, index) => ({
    episode_id: `REGIME_CHANGE:episode-${index + 1}`,
    rule: 'REGIME_CHANGE', start_date: '2024-03-01', end_date: '2024-03-01', start_index: index, end_index: index,
    alert_count: 1, level: 'info' as const, title: `信号 ${index + 1}`, first_alert: regimeAlert, latest_alert: regimeAlert, alerts: [regimeAlert],
  }))
  render(<AlertCenter episodes={collection(episodes)} onChanged={vi.fn()} />)
  await screen.findByDisplayValue('rules-old · admin · 当前')
  expect(screen.getByText(/已载入 101 \/ 101 个/)).toBeInTheDocument()
  const size = screen.getByLabelText('预警每页条数') as HTMLSelectElement
  expect(Array.from(size.options).map(option => option.value)).toEqual(['10', '20', '50', '100'])
  expect(size).toHaveValue('20')
  expect(screen.getByText(/共 101 条 · 第 1 \/ 6 页/)).toBeInTheDocument()
  expect(document.querySelectorAll('.episode-table > tbody > tr')).toHaveLength(20)
  expect(screen.queryByText('信号 21')).not.toBeInTheDocument()
  fireEvent.click(screen.getByRole('button', { name: '第 2 页预警' }))
  expect(screen.getByText(/第 2 \/ 6 页/)).toBeInTheDocument()
  expect(screen.getByText('信号 21')).toBeInTheDocument()
  fireEvent.click(screen.getByRole('button', { name: '第 6 页预警' }))
  expect(document.querySelectorAll('.episode-table > tbody > tr')).toHaveLength(1)
  expect(screen.getByText('信号 101')).toBeInTheDocument()
  fireEvent.change(size, { target: { value: '10' } })
  await waitFor(() => expect(size).toHaveValue('10'))
  expect(screen.getByText(/第 1 \/ 11 页/)).toBeInTheDocument()
  expect(document.querySelectorAll('.episode-table > tbody > tr')).toHaveLength(10)
  fireEvent.click(screen.getByRole('button', { name: '下一页预警' }))
  expect(screen.getByText('信号 11')).toBeInTheDocument()
})
