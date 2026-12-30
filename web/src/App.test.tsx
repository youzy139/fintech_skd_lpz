import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import App from './App'
import * as Auth from './Auth'
import { emptyAlertEpisodes } from './types'

vi.mock('./Chart', () => ({ default: ({ option }: { option: unknown }) => <div data-testid="chart" data-option={JSON.stringify(option)} /> }))
vi.mock('./RegimeChart', () => ({ default: ({ option }: { option: unknown }) => <div data-testid="chart" data-option={JSON.stringify(option)} /> }))

const latest = { date: '2026-04-30', label: '震荡平衡 · C1', confidence: 0.82, model_version: 'test', trained_through: '2026-04-29', features: { volatility: 0.2, momentum: 0.05, correlation: 0.3, sample_count: 30 }, contributions: [{ feature: 'volatility', value: 0.2, standardized: 1.2 }] }
const socialRecord = { source_id: 'source', source_path: '科技.csv', kind: 'social', record_index: 0, event_date: '2024-01-02', title: '<b>原文</b>', payload: { created_at_twitter: '2024-01-02', text: '<b>原文</b>' }, tags: ['人工智能'] }
const responses: Record<string, unknown> = {
  '/api/home/summary': { latest, alert_count: 0, loaded_assets: 39, total_rows: 314318, state_count: 3340 },
  '/api/assets': [{ code: 'SPX.GI', name: '标普500', category: '全球权益', field: 'close', start: '1970-01-02', end: '2026-04-30', rows: 100 }],
  '/api/research/workspace': { workspace_version: 'market-workspace-v1', search: '', category: 'all', watchlist_only: false, watchlist: [], selected_asset: 'SPX.GI', visible_range: 500, revision: 0, updated_at: null },
  '/api/regimes/latest': latest,
  '/api/features/latest': latest,
  '/api/regimes?limit=2000': [latest],
  '/api/alerts/episodes?limit=1000': emptyAlertEpisodes,
  '/api/features/metadata': { feature_contract: { features: [], algorithm: 'test', feature_version: 'test' }, model_parameters: {}, data_version: 'test', input_version: 'test', state_model_version: 'test' },
  '/api/assets/SPX.GI/series?limit=500': { points: [{ date: '2026-04-29', value: 100 }, { date: '2026-04-30', value: 101 }] },
  '/api/data/summary': { total_files: 1046, imported_files: 1046, total_records: 1556492, errors: 0, groups: [{ kind: 'social', files: 1, records: 42 }] },
  '/api/data/overview': { kind: null, files: 1046, records: 1556492, start_date: '1970-01-02', end_date: '2026-04-30', undated_records: 0, granularity: 'year', trend: [{ period: '2024', count: 2 }], fields: [{ name: 'text', non_null_count: 42 }] },
  '/api/data/overview?kind=social': { kind: 'social', files: 1, records: 42, start_date: '2024-01-01', end_date: '2024-01-02', undated_records: 0, granularity: 'day', trend: [{ period: '2024-01-02', count: 42 }], fields: [{ name: 'text', non_null_count: 42 }] },
  '/api/data/facets': {
    topics: [{ tag: '人工智能', records: 1 }],
    fields: [
      { key: 'country', label: '国家编码', values: [{ value: 'CN', records: 17 }, { value: 'US', records: 29 }] },
      { key: 'measure', label: '行情字段', values: [{ value: '收盘价', records: 15 }, { value: '收益率', records: 8 }] },
    ],
  },
  '/api/data/facets?kind=social': { topics: [{ tag: '人工智能', records: 1 }, { tag: '半导体', records: 1 }, { tag: '通胀', records: 1 }, { tag: '外汇', records: 1 }, { tag: '股票市场', records: 1 }, { tag: '政策与监管', records: 1 }], fields: [] },
  '/api/data/records?offset=0&limit=20': { total: 1556492, offset: 0, limit: 20, items: [socialRecord] },
  '/api/data/records?offset=0&limit=20&kind=social': { total: 42, offset: 0, limit: 20, items: [socialRecord] },
  '/api/data/records?offset=0&limit=20&tags=%E4%BA%BA%E5%B7%A5%E6%99%BA%E8%83%BD&match=any&kind=social': { total: 1, offset: 0, limit: 20, items: [socialRecord] },
  '/api/data/records?offset=0&limit=20&tags=%E4%BA%BA%E5%B7%A5%E6%99%BA%E8%83%BD&tags=%E5%8D%8A%E5%AF%BC%E4%BD%93&match=any&kind=social': { total: 1, offset: 0, limit: 20, items: [socialRecord] },
  '/api/data/records?offset=0&limit=20&tags=%E4%BA%BA%E5%B7%A5%E6%99%BA%E8%83%BD&tags=%E5%8D%8A%E5%AF%BC%E4%BD%93&match=all&kind=social': { total: 1, offset: 0, limit: 20, items: [socialRecord] },
  '/api/data/records?offset=20&limit=20&kind=social': { total: 42, offset: 20, limit: 20, items: [{ ...socialRecord, record_index: 20, text: '第二页正文', payload: { text: '第二页正文' } }] },
  '/api/data/files?offset=0&limit=20&kind=social': { total: 1, offset: 0, limit: 20, items: [{ id: 'source', kind: 'social', path: '科技.csv', status: 'imported', record_count: 42, error_count: 0, sheets: [], size: 100 }] },
  '/api/data/files?offset=0&limit=20': { total: 1, offset: 0, limit: 20, items: [{ id: 'source', kind: 'social', path: '科技.csv', status: 'imported', record_count: 42, error_count: 0, sheets: [], size: 100 }] },
  '/api/data/files/source/records?offset=0&limit=20': { total: 42, offset: 0, limit: 20, items: [socialRecord] },
}

async function openDataCenter() {
  render(<App />)
  await screen.findAllByText('震荡平衡 · C1')
  fireEvent.click(screen.getByRole('button', { name: /进入研究工作区/ }))
  await waitFor(() => expect(screen.getByRole('heading', { name: '市场总览' })).toBeInTheDocument())
  fireEvent.click(screen.getByRole('button', { name: /数据中心/ }))
  await waitFor(() => expect(screen.getByRole('heading', { name: '全部数据' })).toBeInTheDocument())
  await screen.findByRole('button', { name: /社交媒体/ })
}

describe('App', () => {
  beforeEach(() => {
    window.history.replaceState(null, '', '/')
    vi.stubGlobal('fetch', vi.fn((path: string) => Promise.resolve({ ok: true, json: () => Promise.resolve(responses[path] ?? (path.startsWith('/api/data/records?') ? { total: 0, offset: 0, limit: 20, items: [] } : undefined)) })))
    vi.stubGlobal('matchMedia', vi.fn((query: string) => ({ matches: false, media: query, addEventListener: vi.fn(), removeEventListener: vi.fn() })))
    vi.spyOn(window, 'scrollTo').mockImplementation(() => {})
    Object.defineProperty(window, 'scrollY', { value: 0, writable: true, configurable: true })
  })
  afterEach(() => { cleanup(); vi.unstubAllGlobals(); vi.restoreAllMocks() })

  it('opens a direct feature link and responds to browser history changes', async () => {
    window.history.replaceState(null, '', '/#/features')
    render(<App />)
    await screen.findByRole('heading', { name: '特征历史走势' })
    window.history.replaceState(null, '', '/#/regimes')
    fireEvent(window, new HashChangeEvent('hashchange'))
    await screen.findByRole('heading', { name: '状态特征热力图' })
    expect(screen.getByRole('button', { name: '状态分析' })).toHaveAttribute('aria-current', 'page')
  })

  it('retries catalog failures while retaining the selected page', async () => {
    window.history.replaceState(null, '', '/#/data')
    let failed = false
    vi.mocked(fetch).mockImplementation((path) => {
      if (path === '/api/data/summary' && !failed) { failed = true; return Promise.reject(new Error('catalog offline')) }
      return Promise.resolve({ ok: true, json: async () => responses[String(path)] }) as Promise<Response>
    })
    render(<App />)
    fireEvent.click(await screen.findByRole('button', { name: '重试数据查询' }))
    await screen.findByRole('button', { name: /社交媒体/ })
    expect(screen.queryByText('catalog offline')).not.toBeInTheDocument()
    expect(window.location.hash).toBe('#/data')
  })

  it('isolates the quote snapshot from research and administration', async () => {
    render(<App />)
    await screen.findByRole('heading', { name: '市场行情' })
    await screen.findAllByText('震荡平衡 · C1')
    expect(vi.mocked(fetch).mock.calls.map(([path]) => path)).toEqual([
      '/api/home/summary', '/api/alerts/episodes?limit=1000', '/api/assets', '/api/assets/SPX.GI/series?limit=500',
    ])
    expect(screen.getByRole('button', { name: /标普500/ })).toHaveTextContent('+1.00%')
    expect(screen.queryByRole('navigation', { name: '系统管理' })).toBeNull()
    expect(screen.queryByRole('navigation', { name: '研究工作区' })).toBeNull()
    expect(screen.getByRole('button', { name: '状态分析' })).toBeEnabled()
    expect(screen.getByText('聚类接近度')).toBeInTheDocument()
    expect(screen.getByText(/三簇等距时为 33.3%，不是预测正确率/)).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: '60日' }))
    expect(screen.getByRole('button', { name: '60日' })).toHaveAttribute('aria-pressed', 'true')
    fireEvent.click(screen.getByRole('button', { name: /进入研究工作区/ }))
    await waitFor(() => expect(screen.getByRole('heading', { name: '市场总览' })).toBeInTheDocument())
    fireEvent.click(screen.getByRole('button', { name: /行情首页/ }))
    await screen.findByRole('heading', { name: '市场行情' })
  })

  it('opens the separate admin area without fetching market data', async () => {
    window.history.replaceState(null, '', '/#/accounts')
    render(<App />)
    await screen.findByRole('navigation', { name: '系统管理' })
    expect(screen.getByRole('heading', { name: '账号权限' })).toBeInTheDocument()
    expect(screen.queryByRole('navigation', { name: '研究工作区' })).toBeNull()
    expect(fetch).not.toHaveBeenCalledWith('/api/home/summary', expect.anything())
    expect(fetch).not.toHaveBeenCalledWith('/api/assets', expect.anything())
  })

  it('loads data pages without repeating market requests and renders safe readable content', async () => {
    await openDataCenter()
    vi.mocked(fetch).mockClear()
    fireEvent.click(screen.getByRole('button', { name: /社交媒体/ }))
    await waitFor(() => expect(screen.getByRole('heading', { name: '社交媒体' })).toBeInTheDocument())
    await waitFor(() => expect(screen.getByText('原文', { selector: 'p' })).toBeInTheDocument())
    const paths = vi.mocked(fetch).mock.calls.map(call => call[0])
    expect(paths).toContain('/api/data/overview?kind=social')
    expect(paths).toContain('/api/data/records?offset=0&limit=20&kind=social')
    expect(paths).not.toContain('/api/regimes?limit=2000')
    expect(paths).not.toContain('/api/assets/SPX.GI/series?limit=500')
    expect(screen.getByText('1 个文件')).toBeInTheDocument()
    expect(screen.getByText('42 条记录')).toBeInTheDocument()
    expect(screen.getByText('帖子正文', { selector: 'dt' })).toBeInTheDocument()
    expect(screen.queryByText('原文', { selector: 'b' })).toBeNull()
  })

  it('paginates records on the server and loads source files only on demand', async () => {
    await openDataCenter()
    fireEvent.click(screen.getByRole('button', { name: /社交媒体/ }))
    await waitFor(() => expect(screen.getByText('原文', { selector: 'p' })).toBeInTheDocument())
    expect(vi.mocked(fetch).mock.calls.map(call => call[0])).not.toContain('/api/data/files?offset=0&limit=20&kind=social')
    fireEvent.click(screen.getByRole('button', { name: '下一页记录' }))
    await waitFor(() => expect(screen.getByText('第二页正文', { selector: 'p' })).toBeInTheDocument())
    expect(fetch).toHaveBeenCalledWith('/api/data/records?offset=20&limit=20&kind=social', expect.anything())
    fireEvent.click(screen.getByText('来源文件与入库核对'))
    await waitFor(() => expect(screen.getByRole('button', { name: '只看此文件' })).toBeInTheDocument())
    fireEvent.click(screen.getByRole('button', { name: '只看此文件' }))
    await waitFor(() => expect(screen.getByText(/正在只看文件：科技.csv/)).toBeInTheDocument())
    expect(fetch).toHaveBeenCalledWith('/api/data/files/source/records?offset=0&limit=20', expect.anything())
  })

  it('filters records by a tag and clears the filter', async () => {
    await openDataCenter()
    fireEvent.click(screen.getByRole('button', { name: /社交媒体/ }))
    const tag = await screen.findByRole('button', { name: /人工智能 1 条/ })
    fireEvent.click(tag)
    await waitFor(() => expect(screen.getByText(/当前标签.*人工智能/)).toBeInTheDocument())
    expect(fetch).toHaveBeenCalledWith('/api/data/records?offset=0&limit=20&tags=%E4%BA%BA%E5%B7%A5%E6%99%BA%E8%83%BD&match=any&kind=social', expect.anything())
    expect(tag).toHaveAttribute('aria-pressed', 'true')
    expect(await screen.findByText(/共 1 条匹配记录/)).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: '清除标签筛选' }))
    await waitFor(() => expect(screen.queryByText(/当前标签.*人工智能/)).not.toBeInTheDocument())
    expect(fetch).toHaveBeenCalledWith('/api/data/records?offset=0&limit=20&kind=social', expect.anything())
  })

  it('combines multiple tags with union and intersection modes', async () => {
    await openDataCenter()
    fireEvent.click(screen.getByRole('button', { name: /社交媒体/ }))
    fireEvent.click(await screen.findByRole('button', { name: /人工智能 1 条/ }))
    fireEvent.click(screen.getByRole('button', { name: /半导体 1 条/ }))
    await waitFor(() => expect(screen.getByText('已选 2/5')).toBeInTheDocument())
    expect(fetch).toHaveBeenCalledWith('/api/data/records?offset=0&limit=20&tags=%E4%BA%BA%E5%B7%A5%E6%99%BA%E8%83%BD&tags=%E5%8D%8A%E5%AF%BC%E4%BD%93&match=any&kind=social', expect.anything())
    fireEvent.change(screen.getByRole('combobox', { name: '标签匹配方式' }), { target: { value: 'all' } })
    await waitFor(() => expect(screen.getByText(/当前标签（全部匹配）/)).toBeInTheDocument())
    expect(fetch).toHaveBeenCalledWith('/api/data/records?offset=0&limit=20&tags=%E4%BA%BA%E5%B7%A5%E6%99%BA%E8%83%BD&tags=%E5%8D%8A%E5%AF%BC%E4%BD%93&match=all&kind=social', expect.anything())
    expect(await screen.findByText(/共 1 条匹配记录/)).toBeInTheDocument()
  })

  it('limits selection to five tags and explains the limit', async () => {
    await openDataCenter()
    fireEvent.click(screen.getByRole('button', { name: /社交媒体/ }))
    const first = await screen.findByRole('button', { name: /人工智能 1 条/ })
    for (const name of ['人工智能', '半导体', '通胀', '外汇', '股票市场']) {
      fireEvent.click(name === '人工智能' ? first : screen.getByRole('button', { name: new RegExp(`${name} 1 条`) }))
    }
    expect(screen.getByText('已选 5/5')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: /政策与监管 1 条/ })).toBeDisabled()
    expect(screen.getByRole('status')).toHaveTextContent('已达到 5 个标签上限')
  })

  it('keeps searchable exact fields out of topic tags and applies title, date and topics to the same server query', async () => {
    await openDataCenter()
    expect(screen.queryByRole('button', { name: /国家编码:CN/ })).not.toBeInTheDocument()
    fireEvent.click(await screen.findByRole('button', { name: '国家编码 全部' }))
    fireEvent.change(screen.getByLabelText('搜索国家编码'), { target: { value: 'cn' } })
    expect(screen.queryByRole('button', { name: 'US 29 条' })).toBeNull()
    fireEvent.click(screen.getByRole('button', { name: 'CN 17 条' }))
    expect(fetch).toHaveBeenCalledWith('/api/data/records?offset=0&limit=20&country=CN', expect.anything())
    expect(screen.getByText('已选 0/5')).toBeVisible()
    fireEvent.click(screen.getByRole('button', { name: '人工智能 1 条' }))
    fireEvent.change(screen.getByLabelText('搜索记录'), { target: { value: 'GDP' } })
    fireEvent.change(screen.getByLabelText('按日期筛选'), { target: { value: '2024-01-02' } })
    fireEvent.click(screen.getByRole('button', { name: '查询记录' }))
    expect(fetch).toHaveBeenCalledWith('/api/data/records?offset=0&limit=20&query=GDP&date=2024-01-02&tags=%E4%BA%BA%E5%B7%A5%E6%99%BA%E8%83%BD&match=any&country=CN', expect.anything())
    fireEvent.click(screen.getByRole('button', { name: '清除国家编码筛选' }))
    expect(fetch).toHaveBeenCalledWith('/api/data/records?offset=0&limit=20&query=GDP&date=2024-01-02&tags=%E4%BA%BA%E5%B7%A5%E6%99%BA%E8%83%BD&match=any', expect.anything())
    fireEvent.click(screen.getByRole('button', { name: '重置筛选' }))
    expect(screen.getByLabelText('搜索记录')).toHaveValue('')
    expect(screen.getByLabelText('按日期筛选')).toHaveValue('')
    expect(screen.getByText('已选 0/5')).toBeVisible()
    expect(await screen.findByText('原文', { selector: 'p' })).toBeVisible()
  })

  it('scopes a field selection to a single file and discards it when switching source types', async () => {
    await openDataCenter()
    fireEvent.click(await screen.findByRole('button', { name: '行情字段 全部' }))
    fireEvent.click(screen.getByRole('button', { name: '收益率 8 条' }))
    fireEvent.click(screen.getByText('来源文件与入库核对'))
    fireEvent.click(await screen.findByRole('button', { name: '只看此文件' }))
    expect(fetch).toHaveBeenCalledWith('/api/data/files/source/records?offset=0&limit=20&measure=%E6%94%B6%E7%9B%8A%E7%8E%87', expect.anything())
    fireEvent.click(screen.getByRole('button', { name: /社交媒体/ }))
    expect(screen.queryByRole('button', { name: '清除行情字段筛选' })).toBeNull()
    expect(await screen.findByText('原文', { selector: 'p' })).toBeVisible()
    expect(fetch).toHaveBeenCalledWith('/api/data/records?offset=0&limit=20&kind=social', expect.anything())
  })

  it('does not issue global queries for a restricted source account, even after clearing a file', async () => {
    vi.spyOn(Auth, 'useAuth').mockReturnValue({
      enabled: true,
      user: { username: 'limited', role: 'observer', domains: ['catalog'], assets: [], sources: ['source'], expires_at: null, can_control_replay: false },
    })
    window.history.replaceState(null, '', '/#/data')
    render(<App />)
    fireEvent.click(await screen.findByRole('button', { name: '只看此文件' }))
    expect(await screen.findByText('原文', { selector: 'p' })).toBeVisible()
    fireEvent.click(screen.getByRole('button', { name: '清除文件筛选' }))
    expect(screen.queryByText('来源质量与保留策略')).toBeNull()
    expect(screen.queryByLabelText('搜索记录')).toBeNull()
    expect(vi.mocked(fetch).mock.calls.map(([path]) => path)).toEqual(['/api/data/files?offset=0&limit=20', '/api/data/files/source/records?offset=0&limit=20'])
  })

  it('reports missing facet support and retries only the facet request', async () => {
    window.history.replaceState(null, '', '/#/data')
    let failed = false
    vi.mocked(fetch).mockImplementation(async path => {
      if (!failed && path === '/api/data/facets') {
        failed = true
        return { ok: false, status: 404, json: async () => ({ detail: 'Not Found' }) } as Response
      }
      return { ok: true, json: async () => responses[String(path)] } as Response
    })
    render(<App />)
    expect(await screen.findByText(/主题与字段筛选暂不可用/)).toBeVisible()
    expect(screen.queryByRole('button', { name: '国家编码 全部' })).toBeNull()
    expect(screen.getByLabelText('搜索记录')).toBeEnabled()
    vi.mocked(fetch).mockClear()
    fireEvent.click(screen.getByRole('button', { name: '重试筛选项' }))
    expect(await screen.findByRole('button', { name: '国家编码 全部' })).toBeVisible()
    expect(vi.mocked(fetch).mock.calls.map(([path]) => path)).toEqual(['/api/data/facets'])
  })

  it('renders feature heatmap values and preserves missing data as null', async () => {
    const original = responses['/api/regimes?limit=2000']
    const early = { ...latest, date: '2015-01-05', features: { ...latest.features, trend: null } }
    responses['/api/regimes?limit=2000'] = [early, latest]
    try {
      render(<App />)
      await screen.findAllByText('震荡平衡 · C1')
      fireEvent.click(screen.getByRole('button', { name: /进入研究工作区/ }))
      fireEvent.click(await screen.findByRole('button', { name: /状态分析/ }))
      expect(await screen.findByText('状态特征热力图')).toBeInTheDocument()
      expect(screen.getByText(/灰色为缺失值，不按 0 处理/)).toBeInTheDocument()
      const charts = screen.getAllByTestId('chart')
      const heat = JSON.parse(charts[1].getAttribute('data-option')!)
      const missing = heat.series[0].data.find((point: unknown[]) => point[0] === '2015-01-05' && point[1] === 4)
      expect(missing[2]).toBeNull()
      expect(missing[3]).toBeNull()
    } finally { responses['/api/regimes?limit=2000'] = original }
  })

  it('loads only authorized assets and series for an asset-scoped account', async () => {
    vi.spyOn(Auth, 'useAuth').mockReturnValue({
      enabled: true,
      user: { username: 'scoped', role: 'observer', domains: ['market', 'catalog'], assets: ['SPX.GI'], sources: ['*'], expires_at: null, can_control_replay: false },
    })
    window.history.replaceState(null, '', '/#/overview')
    responses['/api/assets/SPX.GI/series?limit=500'] = { code: 'SPX.GI', name: '标普500', field: 'close', unit: '点', points: [{ date: '2026-04-30', value: 100 }] }
    render(<App />)
    await screen.findByText('当前账号仅显示已授权资产。')
    await waitFor(() => expect(screen.getByRole('button', { name: '导出 CSV' })).toBeEnabled())
    const paths = vi.mocked(fetch).mock.calls.map(call => call[0])
    expect(paths).toContain('/api/assets')
    expect(paths).toContain('/api/assets/SPX.GI/series?limit=500')
    expect(paths).not.toContain('/api/home/summary')
    expect(paths).not.toContain('/api/regimes/latest')
    expect(paths).not.toContain('/api/regimes?limit=2000')
    expect(paths).not.toContain('/api/alerts/episodes?limit=1000')
    expect(screen.queryByRole('button', { name: '状态分析' })).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: /数据中心/ })).toBeInTheDocument()
  })

  it('animates scrolling and finishes at exact scrollTop zero', () => {
    const frames = new Map<number, FrameRequestCallback>()
    let nextId = 0
    vi.stubGlobal('requestAnimationFrame', vi.fn((callback: FrameRequestCallback) => { frames.set(++nextId, callback); return nextId }))
    vi.stubGlobal('cancelAnimationFrame', vi.fn((id: number) => frames.delete(id)))
    vi.spyOn(performance, 'now').mockReturnValue(0)
    render(<App />)
    document.documentElement.scrollTop = 600
    Object.defineProperty(window, 'scrollY', { value: 600, writable: true })
    fireEvent.scroll(window)
    const button = screen.getByRole('button', { name: '回到顶部' })
    expect(button.className).toContain('visible')
    fireEvent.click(button)
    expect(document.documentElement.style.scrollBehavior).toBe('auto')
    let now = 0
    while (frames.size) {
      const callbacks = [...frames.values()]
      frames.clear()
      callbacks.forEach(callback => callback(now))
      now += 200
    }
    expect(document.documentElement.scrollTop).toBe(0)
    expect(document.body.scrollTop).toBe(0)
    expect(document.documentElement.style.scrollBehavior).toBe('')
  })
})
