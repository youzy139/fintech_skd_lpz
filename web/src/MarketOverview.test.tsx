import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import MarketOverview from './MarketOverview'
import { emptyAlertEpisodes, type AlertEpisodeCollection, type ResearchWorkspace } from './types'

vi.mock('./Chart', () => ({ default: ({ option }: { option: { series: { data: number[] }[] } }) => <div data-testid="chart" data-count={option.series[0].data.length} /> }))
const latest = { date: '2026-04-30', label: '震荡平衡 · C1', confidence: 0.82, model_version: 'test', trained_through: '2026-04-29', features: { volatility: 0.2, momentum: 0.05, correlation: 0.3, sample_count: 30 }, contributions: [] }
const assets = [
  { code: 'SPX.GI', name: '标普500', category: '全球权益', field: 'close', start: '2020-01-01', end: '2026-04-30', rows: 100 },
  { code: 'BOND.YIELD', name: '示例国债', category: '债券', field: 'yield', start: '2020-01-01', end: '2026-04-30', rows: 100 },
]
const points = Array.from({ length: 100 }, (_, index) => ({ date: new Date(Date.UTC(2026, 0, index + 1)).toISOString().slice(0, 10), value: index + 1 }))
let observations: typeof points
const defaultWorkspace: ResearchWorkspace = { workspace_version: 'market-workspace-v1', search: '', category: 'all', watchlist_only: false, watchlist: [], selected_asset: 'SPX.GI', visible_range: 500, revision: 0, updated_at: null }
let storedWorkspace: ResearchWorkspace
let failSave: boolean

const props = { assets, latest, episodes: emptyAlertEpisodes, loading: false, onRefresh: vi.fn(), onNavigate: vi.fn() }

describe('MarketOverview asset browser', () => {
  beforeEach(() => {
    window.history.replaceState(null, '', '/#/overview')
    storedWorkspace = { ...defaultWorkspace, watchlist: [] }
    observations = points
    failSave = false
    vi.stubGlobal('fetch', vi.fn((path: string, init?: RequestInit) => {
      if (path === '/api/research/workspace') {
        if (init?.method === 'PUT') {
          if (failSave) return Promise.resolve({ ok: false, status: 503, json: async () => ({ detail: 'save offline' }) })
          const draft = JSON.parse(String(init.body)) as Partial<ResearchWorkspace>
          storedWorkspace = { ...storedWorkspace, ...draft, revision: storedWorkspace.revision + 1, updated_at: 1_800_000_000 }
        }
        return Promise.resolve({ ok: true, json: async () => storedWorkspace })
      }
      const code = path.includes('BOND.YIELD') ? 'BOND.YIELD' : 'SPX.GI'
      const isYield = code === 'BOND.YIELD'
      return Promise.resolve({ ok: true, json: async () => ({ code, name: code, field: isYield ? 'yield' : 'close', unit: isYield ? 'percent' : 'source_close', points: observations }) })
    }))
  })
  afterEach(() => { cleanup(); vi.unstubAllGlobals() })

  it('computes changes from the visible observations and keeps observation dates separate from the model date', async () => {
    render(<MarketOverview {...props} />)
    await screen.findByTestId('chart')
    expect(screen.getByText('聚类接近度')).toBeInTheDocument()
    expect(screen.getByText(/三簇等距时为 33.3%，不是预测正确率/)).toBeInTheDocument()
    expect(screen.getByText('2026-04-10')).toBeInTheDocument()
    expect(screen.getByText('+1.01%')).toHaveClass('positive')
    expect(screen.getByText('+9900.00%')).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: '60 日' }))
    expect(screen.getByText('+143.90%')).toBeInTheDocument()
    expect(screen.getByText('41.00')).toBeInTheDocument()
    expect(screen.queryByText('+9900.00%')).not.toBeInTheDocument()
    expect(vi.mocked(fetch).mock.calls.filter(([path]) => String(path).includes('/series?'))).toHaveLength(1)
  })

  it('shows percentage-point yield data as percentages and compares changes in basis points', async () => {
    observations = [{ date: '2026-01-01', value: 2.4 }, { date: '2026-01-02', value: 2.5 }, { date: '2026-01-05', value: 2.465 }]
    storedWorkspace.selected_asset = 'BOND.YIELD'
    render(<MarketOverview {...props} />)
    await screen.findByTestId('chart')
    expect(screen.getByText('2.465%')).toHaveClass('negative')
    expect(screen.getByText('-3.50 BP')).toHaveClass('negative')
    expect(screen.getByText('+6.50 BP')).toHaveClass('positive')
    expect(screen.queryByText('涨跌幅')).not.toBeInTheDocument()
  })

  it('leaves single-point changes neutral and clears the plot and CSV when a search has no results', async () => {
    observations = [{ date: '2026-01-01', value: 12 }]
    render(<MarketOverview {...props} />)
    await screen.findByTestId('chart')
    expect(screen.getByText('涨跌幅').nextElementSibling).toHaveTextContent('—')
    expect(screen.getByText('区间涨跌幅').nextElementSibling).toHaveAttribute('class', '')
    fireEvent.change(screen.getByLabelText('搜索资产'), { target: { value: '不存在的资产' } })
    expect(screen.getByText('无匹配资产')).toBeInTheDocument()
    expect(screen.queryByTestId('chart')).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: '导出 CSV' })).toBeDisabled()
  })

  it('keeps a restricted shared view within the authorized directory and exposes no market-wide actions', async () => {
    window.history.replaceState(null, '', '/#/overview?share=market-workspace-v1&selected=SPX.GI&watch=SPX.GI')
    render(<MarketOverview {...props} assets={[assets[1]]} latest={null} />)
    await screen.findByTestId('chart')
    expect(screen.getByText(/已打开分享视图并按当前可用资产裁剪/)).toBeInTheDocument()
    expect(vi.mocked(fetch).mock.calls.map(([path]) => path)).toEqual(['/api/research/workspace', '/api/assets/BOND.YIELD/series?limit=500'])
    expect(screen.queryByText('当前市场状态')).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: '打开历史回放' })).not.toBeInTheDocument()
  })

  it('filters assets, loads the selected series and changes the visible range', async () => {
    render(<MarketOverview {...props} />)
    await waitFor(() => expect(fetch).toHaveBeenCalledWith('/api/assets/SPX.GI/series?limit=500', expect.anything()))
    expect(await screen.findByTestId('chart')).toHaveAttribute('data-count', '100')
    fireEvent.change(screen.getByLabelText('搜索资产'), { target: { value: '国债' } })
    expect(screen.queryByRole('button', { name: /标普500 SPX.GI/ })).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: /示例国债 BOND.YIELD/ }))
    await waitFor(() => expect(fetch).toHaveBeenCalledWith('/api/assets/BOND.YIELD/series?limit=500', expect.anything()))
    fireEvent.click(screen.getByRole('button', { name: '60 日' }))
    expect(await screen.findByTestId('chart')).toHaveAttribute('data-count', '60')
    expect(screen.getByText(/收益率（非价格）/)).toBeInTheDocument()
  })

  it('saves and restores the watchlist, selected asset and visible range', async () => {
    const first = render(<MarketOverview {...props} />)
    await screen.findByTestId('chart')
    fireEvent.click(screen.getByRole('button', { name: '将示例国债加入观察列表' }))
    fireEvent.click(screen.getByRole('button', { name: '只看观察列表 · 1' }))
    fireEvent.click(screen.getByRole('button', { name: '60 日' }))
    await screen.findByTestId('chart')
    fireEvent.click(screen.getByRole('button', { name: '保存工作区' }))
    await waitFor(() => expect(screen.getByRole('status')).toHaveTextContent('已保存'))
    const write = vi.mocked(fetch).mock.calls.find(([path, init]) => path === '/api/research/workspace' && (init as RequestInit | undefined)?.method === 'PUT')
    expect(JSON.parse(String(write?.[1]?.body))).toMatchObject({ watchlist: ['BOND.YIELD'], watchlist_only: true, selected_asset: 'BOND.YIELD', visible_range: 60 })
    first.unmount()
    render(<MarketOverview {...props} />)
    await waitFor(() => expect(screen.getByLabelText('搜索资产')).toBeEnabled())
    expect(screen.getByRole('button', { name: '查看全部资产 · 1' })).toHaveAttribute('aria-pressed', 'true')
    expect(screen.getByRole('button', { name: /示例国债 BOND.YIELD/ })).toHaveAttribute('aria-pressed', 'true')
    expect(screen.queryByRole('button', { name: /标普500 SPX.GI/ })).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: '60 日' })).toHaveAttribute('aria-pressed', 'true')
    expect(await screen.findByTestId('chart')).toHaveAttribute('data-count', '60')
  })

  it('opens a shared view without overwriting the saved workspace', async () => {
    const first = render(<MarketOverview {...props} />)
    await screen.findByTestId('chart')
    fireEvent.click(screen.getByRole('button', { name: '将示例国债加入观察列表' }))
    fireEvent.click(screen.getByRole('button', { name: '只看观察列表 · 1' }))
    fireEvent.click(screen.getByRole('button', { name: '60 日' }))
    await screen.findByTestId('chart')
    fireEvent.click(screen.getByRole('button', { name: '复制研究链接' }))
    const link = await screen.findByLabelText('研究链接')
    expect((link as HTMLInputElement).value).toContain('share=market-workspace-v1')
    expect(vi.mocked(fetch).mock.calls.filter(([, init]) => (init as RequestInit | undefined)?.method === 'PUT')).toHaveLength(0)
    first.unmount()
    window.history.replaceState(null, '', (link as HTMLInputElement).value)
    render(<MarketOverview {...props} />)
    expect(await screen.findByText(/已打开分享视图/)).toBeInTheDocument()
    await waitFor(() => expect(screen.getByLabelText('搜索资产')).toBeEnabled())
    expect(screen.getByRole('button', { name: /示例国债 BOND.YIELD/ })).toHaveAttribute('aria-pressed', 'true')
    expect(screen.getByRole('button', { name: '60 日' })).toHaveAttribute('aria-pressed', 'true')
    expect(screen.getByRole('button', { name: '保存工作区' })).toBeEnabled()
    expect(vi.mocked(fetch).mock.calls.filter(([, init]) => (init as RequestInit | undefined)?.method === 'PUT')).toHaveLength(0)
    fireEvent.click(screen.getByRole('button', { name: '恢复已保存工作区' }))
    await waitFor(() => expect(screen.getByRole('button', { name: /标普500 SPX.GI/ })).toHaveAttribute('aria-pressed', 'true'))
    expect(screen.getByRole('button', { name: '只看观察列表 · 0' })).toHaveAttribute('aria-pressed', 'false')
    expect(window.location.hash).toBe('#/overview')
    expect(storedWorkspace).toEqual(defaultWorkspace)
  })

  it('keeps unsaved changes visible after a failure and retries explicitly', async () => {
    failSave = true
    render(<MarketOverview {...props} />)
    await screen.findByTestId('chart')
    fireEvent.click(screen.getByRole('button', { name: '将示例国债加入观察列表' }))
    fireEvent.click(screen.getByRole('button', { name: '保存工作区' }))
    expect(await screen.findByText('save offline')).toBeInTheDocument()
    expect(screen.getByRole('status')).toHaveTextContent('保存未完成')
    expect(screen.getByRole('button', { name: '保存工作区' })).toBeEnabled()
    failSave = false
    fireEvent.click(screen.getByRole('button', { name: '保存工作区' }))
    await waitFor(() => expect(screen.getByRole('status')).toHaveTextContent('已保存'))
    expect(storedWorkspace.watchlist).toEqual(['BOND.YIELD'])
  })

  it('shows aggregated alert episodes without hiding the raw record count', async () => {
    const alert = { date: '2026-04-30', rule: 'HIGH_VOLATILITY', level: 'high' as const, title: '市场波动率异常', evidence: '波动率超过阈值' }
    const episodes: AlertEpisodeCollection = {
      ...emptyAlertEpisodes, raw_alert_count: 3, episode_count: 1,
      episodes_by_level: { high: 1, medium: 0, info: 0 },
      episodes: [{
        episode_id: 'HIGH_VOLATILITY:2026-04-28', rule: 'HIGH_VOLATILITY', start_date: '2026-04-28', end_date: '2026-04-30',
        start_index: 0, end_index: 2, alert_count: 3, level: 'high', title: alert.title, first_alert: alert, latest_alert: alert, alerts: [alert],
      }],
    }
    render(<MarketOverview {...props} episodes={episodes} />)
    await screen.findByTestId('chart')
    expect(screen.getByText('1 个区间 · 3 条逐日记录')).toBeInTheDocument()
    expect(screen.getByText('2026-04-28 ～ 2026-04-30')).toBeInTheDocument()
    expect(screen.getByText('3 个状态日')).toBeInTheDocument()
    expect(screen.getByText(/同规则连续状态日已合并/)).toBeInTheDocument()
  })

  it('offers a direct recovery when the saved watchlist-only view is empty', async () => {
    storedWorkspace = { ...defaultWorkspace, watchlist_only: true, watchlist: [], selected_asset: '' }
    render(<MarketOverview {...props} />)
    expect(await screen.findByText('观察列表为空，请先加入资产')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /标普500 SPX.GI/ })).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: '显示全部资产' }))
    expect(await screen.findByRole('button', { name: /标普500 SPX.GI/ })).toHaveAttribute('aria-pressed', 'true')
    expect(await screen.findByTestId('chart')).toBeInTheDocument()
  })
})
