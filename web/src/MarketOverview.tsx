import { useEffect, useMemo, useState } from 'react'
import Chart from './Chart'
import Icon from './Icon'
import { useAuth } from './Auth'
import { api } from './api'
import { chartAxis, chartColors } from './chartTheme'
import { downloadCsv, numeric, percent } from './format'
import { confidenceHint, confidenceLabel, featureNames } from './labels'
import { buildMarketWorkspaceLink, emptyMarketWorkspace, parseMarketWorkspaceLink, restrictSharedWorkspace, type MarketWorkspaceDraft } from './researchLinks'
import { EpisodeList, ErrorMessage, Loading } from './ui'
import type { AlertEpisodeCollection, Asset, AssetSeries, Regime, ResearchWorkspace } from './types'
import { allowedPages, type Page } from './navigation'
import './market-overview.css'

type WorkspaceDraft = MarketWorkspaceDraft
const draftOf = (result: ResearchWorkspace): WorkspaceDraft => ({ search: result.search, category: result.category, watchlist_only: result.watchlist_only, watchlist: result.watchlist, selected_asset: result.selected_asset, visible_range: result.visible_range })
const sameWorkspace = (left: WorkspaceDraft, right: WorkspaceDraft) => JSON.stringify(left) === JSON.stringify(right)

const quoteNumber = new Intl.NumberFormat('zh-CN', { minimumFractionDigits: 2, maximumFractionDigits: 6 })
const tone = (change: number | null | undefined) => !change ? '' : change > 0 ? 'positive' : 'negative'
const formatQuote = (value: number | undefined, unit: string) =>
  value === undefined || !Number.isFinite(value) ? '—' : quoteNumber.format(value) + (unit === 'percent' ? '%' : '')

function QuoteSummary({ points, field, unit }: Pick<AssetSeries, 'points' | 'field' | 'unit'>) {
  const previous = points.at(-2)?.value
  const last = points.at(-1)?.value
  const isYield = field === 'yield'
  const values = points.map(point => point.value).filter(Number.isFinite)
  const difference = (base: number | undefined) =>
    last !== undefined && base !== undefined && Number.isFinite(last - base) ? last - base : null
  const change = difference(previous)
  const interval = points.length > 1 ? difference(points[0].value) : null
  function formatChange(delta: number | null, base: number | undefined) {
    if (delta === null || base === undefined || last === undefined) return '—'
    const sign = delta > 0 ? '+' : ''
    if (isYield) return unit === 'percent' ? `${sign}${quoteNumber.format(delta * 100)} BP` : sign + quoteNumber.format(delta)
    return base > 0 && last > 0 ? sign + percent(delta / base) : '—'
  }
  const dayLabel = formatChange(change, previous)
  const intervalLabel = formatChange(interval, points[0]?.value)
  return <div className="quote-summary">
    <div className="quote-now">
      <span>{isYield ? '收益率（非价格）' : '最新收盘价'}</span>
      <strong className={tone(change)}>{formatQuote(last, unit)}</strong>
    </div>
    <dl>
      <div><dt>{isYield ? '较前值' : '涨跌幅'}</dt><dd className={dayLabel === '—' ? '' : tone(change)}>{dayLabel}</dd></div>
      <div><dt>{isYield ? '前值' : '前收盘'}</dt><dd>{formatQuote(previous, unit)}</dd></div>
      <div><dt>区间最高</dt><dd>{formatQuote(values.length ? Math.max(...values) : undefined, unit)}</dd></div>
      <div><dt>区间最低</dt><dd>{formatQuote(values.length ? Math.min(...values) : undefined, unit)}</dd></div>
      <div><dt>{isYield ? '区间变化' : '区间涨跌幅'}</dt><dd className={intervalLabel === '—' ? '' : tone(interval)}>{intervalLabel}</dd></div>
    </dl>
  </div>
}

export default function MarketOverview({ assets, latest, episodes, loading, onRefresh, onNavigate }: { assets: Asset[]; latest: Regime | null; episodes: AlertEpisodeCollection; loading: boolean; onRefresh: () => void; onNavigate: (page: Page) => void }) {
  const { user } = useAuth()
  const canReplay = allowedPages(user.domains, user.role, user.assets).includes('replay')
  const [workspace, setWorkspace] = useState<WorkspaceDraft>(emptyMarketWorkspace)
  const [savedWorkspace, setSavedWorkspace] = useState<WorkspaceDraft | null>(null)
  const [shareViewActive, setShareViewActive] = useState(false)
  const [shareNotice, setShareNotice] = useState('')
  const [shareUrl, setShareUrl] = useState('')
  const [shareMessage, setShareMessage] = useState('')
  const [workspaceStatus, setWorkspaceStatus] = useState<'loading' | 'ready' | 'error'>('loading')
  const [workspaceError, setWorkspaceError] = useState('')
  const [workspaceAttempt, setWorkspaceAttempt] = useState(0)
  const [saving, setSaving] = useState(false)
  const [saveError, setSaveError] = useState('')
  const [savedAt, setSavedAt] = useState<number | null>(null)
  const [series, setSeries] = useState<AssetSeries | null>(null)
  const [seriesError, setSeriesError] = useState('')
  const [seriesLoading, setSeriesLoading] = useState(false)
  const [seriesAttempt, setSeriesAttempt] = useState(0)
  const filteredAssets = useMemo(() => assets.filter(item => (!workspace.watchlist_only || workspace.watchlist.includes(item.code)) && (workspace.category === 'all' || item.category === workspace.category) && `${item.name} ${item.code}`.toLowerCase().includes(workspace.search.trim().toLowerCase())), [assets, workspace.category, workspace.search, workspace.watchlist, workspace.watchlist_only])
  const dirty = savedWorkspace !== null && !sameWorkspace(workspace, savedWorkspace)
  const selected = filteredAssets.find(item => item.code === workspace.selected_asset)

  function applySharedLink(): boolean {
    const parsed = parseMarketWorkspaceLink(window.location.hash)
    if (!parsed) return false
    setSaveError('')
    if (!parsed.workspace) { setShareNotice(parsed.error ?? '研究链接无效，已保留当前工作区'); return true }
    const restricted = restrictSharedWorkspace(parsed.workspace, assets)
    setWorkspace(restricted.workspace); setShareViewActive(true)
    setShareNotice(restricted.pruned ? '已打开分享视图并按当前可用资产裁剪，尚未覆盖已保存工作区。' : '已打开分享视图，尚未覆盖已保存工作区。')
    return true
  }

  useEffect(() => {
    const controller = new AbortController()
    setWorkspaceStatus('loading'); setWorkspaceError(''); setSavedWorkspace(null)
    api<ResearchWorkspace>('/api/research/workspace', controller.signal).then(result => {
      if (controller.signal.aborted) return
      const draft = draftOf(result)
      setSavedWorkspace(draft); setSavedAt(result.updated_at)
      if (!applySharedLink()) { setWorkspace(draft); setShareViewActive(false); setShareNotice('') }
      setWorkspaceStatus('ready')
    }).catch(reason => {
      if (!controller.signal.aborted) { applySharedLink(); setWorkspaceError(reason instanceof Error ? reason.message : '研究工作区加载失败'); setWorkspaceStatus('error') }
    })
    return () => controller.abort()
  }, [workspaceAttempt])

  useEffect(() => {
    const sync = () => { applySharedLink() }
    window.addEventListener('hashchange', sync)
    return () => window.removeEventListener('hashchange', sync)
  }, [assets])

  useEffect(() => {
    if (!selected && (filteredAssets.length || workspace.selected_asset)) updateWorkspace({ selected_asset: filteredAssets[0]?.code ?? '' })
  }, [filteredAssets, selected, workspace.selected_asset])

  useEffect(() => {
    if (workspaceStatus === 'loading') return
    if (!selected) { setSeries(null); setSeriesLoading(false); setSeriesError(''); return }
    const controller = new AbortController()
    setSeries(null); setSeriesLoading(true); setSeriesError('')
    api<AssetSeries>(`/api/assets/${encodeURIComponent(selected.code)}/series?limit=500`, controller.signal)
      .then(result => { if (!controller.signal.aborted) setSeries(result) })
      .catch(reason => { if (!controller.signal.aborted) setSeriesError(reason instanceof Error ? reason.message : '资产序列加载失败') })
      .finally(() => { if (!controller.signal.aborted) setSeriesLoading(false) })
    return () => controller.abort()
  }, [selected?.code, workspaceStatus, seriesAttempt])

  useEffect(() => { setShareUrl(''); setShareMessage('') }, [workspace])

  function updateWorkspace(changes: Partial<WorkspaceDraft>) {
    setSaveError('')
    setWorkspace(current => ({ ...current, ...changes }))
  }

  function toggleWatchlist(code: string) {
    setSaveError('')
    setWorkspace(current => ({ ...current, watchlist: current.watchlist.includes(code) ? current.watchlist.filter(item => item !== code) : [...current.watchlist, code] }))
  }

  async function saveWorkspace() {
    if (workspaceStatus !== 'ready' || saving || !dirty) return
    const requested = { ...workspace, watchlist: [...workspace.watchlist] }
    setSaving(true); setSaveError('')
    try {
      const result = await api<ResearchWorkspace>('/api/research/workspace', undefined, { method: 'PUT', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(requested) })
      const saved = draftOf(result)
      setSavedWorkspace(saved); setSavedAt(result.updated_at)
      setWorkspace(current => sameWorkspace(current, requested) ? saved : current)
      setShareViewActive(false); setShareNotice('')
    } catch (reason) {
      setSaveError(reason instanceof Error ? reason.message : '研究工作区保存失败')
    } finally { setSaving(false) }
  }

  async function copyResearchLink() {
    const link = buildMarketWorkspaceLink(workspace)
    setShareUrl(link)
    try {
      if (!navigator.clipboard?.writeText) throw new Error('clipboard unavailable')
      await navigator.clipboard.writeText(link)
      setShareMessage('研究链接已复制；接收者打开后需显式保存才会覆盖其工作区。')
    } catch {
      setShareMessage('链接已生成，请选中下方文本手动复制。')
    }
  }

  function restoreSavedWorkspace() {
    if (!savedWorkspace) return
    setWorkspace(savedWorkspace); setShareViewActive(false); setShareNotice(''); setShareMessage('')
    const url = new URL(window.location.href)
    url.hash = '/overview'
    window.history.replaceState(null, '', url.toString())
  }

  const currentSeries = selected && series?.code === selected.code ? series : null
  const visiblePoints = useMemo(() => currentSeries?.points.slice(-workspace.visible_range) ?? [], [currentSeries, workspace.visible_range])
  const priceOption = useMemo(() => ({
    animation: false,
    grid: { left: 65, right: 35, top: 18, bottom: 34 },
    tooltip: {
      trigger: 'axis' as const, confine: true,
      axisPointer: { type: 'cross' as const, label: { backgroundColor: '#354762' } },
    },
    xAxis: {
      ...chartAxis, type: 'category' as const, data: visiblePoints.map(point => point.date), boundaryGap: false,
      axisLabel: { ...chartAxis.axisLabel, fontSize: 11, hideOverlap: true, margin: 12 },
    },
    yAxis: {
      ...chartAxis, type: 'value' as const, scale: true,
      axisLabel: { ...chartAxis.axisLabel, fontSize: 11, formatter: currentSeries?.unit === 'percent' ? '{value}%' : '{value}' },
      splitLine: { lineStyle: { color: chartColors.grid, type: 'dashed' as const } },
    },
    series: [{
      name: currentSeries?.unit === 'percent' ? '收益率 (%)' : '收盘价',
      type: 'line' as const, data: visiblePoints.map(point => point.value),
      showSymbol: visiblePoints.length === 1, symbol: 'circle', symbolSize: 6,
      itemStyle: { color: '#246ae0' }, lineStyle: { width: 1.8 },
      areaStyle: { color: { type: 'linear' as const, x: 0, y: 0, x2: 0, y2: 1, colorStops: [{ offset: 0, color: '#347af048' }, { offset: 1, color: '#347af003' }] } },
    }],
  }), [currentSeries, visiblePoints])
  const watchAction = workspace.watchlist_only ? '查看全部资产' : '只看观察列表'
  const initializing = workspaceStatus === 'loading'
  const lastDate = visiblePoints.at(-1)?.date

  return <div className="market-overview">
    {!latest && <div className="market-notice"><strong>当前账号仅显示已授权资产。</strong>可查看走势及导出 CSV，全市场状态、预警和回放需要完整资产权限。</div>}
    {shareNotice && <div className="market-notice"><span>{shareNotice}</span>{shareViewActive && <button className="text-button" disabled={!savedWorkspace} onClick={restoreSavedWorkspace}>恢复已保存工作区</button>}</div>}
    {shareUrl && <div className="market-notice">
      <span>{shareMessage}</span>
      <input aria-label="研究链接" readOnly value={shareUrl} onFocus={event => event.currentTarget.select()} />
      <button className="quiet" aria-label="收起分享内容" onClick={() => setShareUrl('')}><Icon name="close" /></button>
    </div>}
    {workspaceError && <ErrorMessage message={workspaceError} onRetry={() => setWorkspaceAttempt(value => value + 1)} retryLabel="重试工作区" />}
    {saveError && <div className="error" role="alert">{saveError}</div>}

    <div className="quote-layout">
      <section className="quote-directory">
        <div className="quote-heading">
          <h2>资产目录 <small>{filteredAssets.length} / {assets.length}</small></h2>
          <button className="quote-watch" aria-pressed={workspace.watchlist_only}
            title={watchAction} aria-label={`${watchAction} · ${workspace.watchlist.length}`}
            disabled={initializing} onClick={() => updateWorkspace({ watchlist_only: !workspace.watchlist_only })}>
            <span aria-hidden="true">★</span> 自选 {workspace.watchlist.length}
          </button>
        </div>
        <div className="quote-filter">
          <label><Icon name="search" /><input type="search" aria-label="搜索资产" placeholder="名称或代码" maxLength={100}
            disabled={initializing} value={workspace.search} onChange={event => updateWorkspace({ search: event.target.value })} /></label>
          <select aria-label="资产类别" disabled={initializing} value={workspace.category} onChange={event => updateWorkspace({ category: event.target.value })}>
            <option value="all">全部类别</option>
            {[...new Set(assets.map(item => item.category))].map(category => <option key={category}>{category}</option>)}
          </select>
        </div>
        <div className="quote-list">
          {filteredAssets.map(item => {
            const watched = workspace.watchlist.includes(item.code)
            const active = item.code === selected?.code
            return <div className={`quote-entry${active ? ' is-selected' : ''}`} key={item.code}>
              <button className="quote-select" disabled={initializing} aria-pressed={active} onClick={() => updateWorkspace({ selected_asset: item.code })}>
                <span><strong title={item.name}>{item.name}</strong><small title={item.code}>{item.code}</small></span>
                <em title={item.category}>{item.category}</em>
              </button>
              <button className="quote-star" disabled={initializing} aria-label={`将${item.name}${watched ? '移出' : '加入'}观察列表`}
                aria-pressed={watched} title={watched ? '移出观察列表' : '加入观察列表'} onClick={() => toggleWatchlist(item.code)}>
                <span aria-hidden="true">{watched ? '★' : '☆'}</span>
              </button>
            </div>
          })}
          {!filteredAssets.length && <div className="empty">{workspace.watchlist_only && !workspace.watchlist.length
            ? <><p>观察列表为空，请先加入资产</p><button className="quiet" onClick={() => updateWorkspace({ watchlist_only: false })}>显示全部资产</button></>
            : '无匹配资产'}</div>}
        </div>
        <div className="quote-actions">
          <button disabled={initializing} onClick={() => void copyResearchLink()}><Icon name="share" />复制研究链接</button>
          <button disabled={workspaceStatus !== 'ready' || saving || !dirty} onClick={() => void saveWorkspace()}><Icon name="save" />{saving ? '正在保存…' : '保存工作区'}</button>
          <p className="workspace-status" role="status">{initializing ? '正在读取当前账号的研究工作区…' : workspaceStatus === 'error' ? '工作区未加载，当前修改仅保留在本页。' : saving ? '正在保存筛选、自选和走势范围…' : saveError ? '保存未完成，请处理后重试。' : dirty ? '有未保存的研究偏好。' : savedAt ? `已保存 · ${new Date(savedAt * 1000).toLocaleString('zh-CN')}` : '筛选、自选和走势范围可保存至当前账号'}</p>
        </div>
      </section>

      <section className="asset-chart-panel" aria-label="资产走势">
        <div className="quote-heading">
          <div className="quote-title">
            <h2>{selected?.name ?? '请选择资产'}</h2>
            <span>{selected?.code}</span>
            {selected && <small>{selected.category}</small>}
          </div>
          <button className="quiet" disabled={loading || seriesLoading || initializing}
            onClick={() => { onRefresh(); setSeriesAttempt(value => value + 1) }}>
            <Icon name="refresh" />{loading ? '正在刷新…' : '刷新数据'}
          </button>
        </div>
        <QuoteSummary points={visiblePoints} field={currentSeries?.field ?? selected?.field ?? ''} unit={currentSeries?.unit ?? ''} />
        <div className="quote-range">
          <div role="group" aria-label="观测范围">
            {([60, 250, 500] as const).map(value => <button key={value} aria-pressed={workspace.visible_range === value}
              disabled={initializing} onClick={() => updateWorkspace({ visible_range: value })}>{value} 日</button>)}
          </div>
          <span>历史行情{lastDate && <> · 截至 <time>{lastDate}</time></>}</span>
        </div>
        <div className="quote-plot">
          {seriesError ? <ErrorMessage message={seriesError} onRetry={() => setSeriesAttempt(value => value + 1)} retryLabel="重试走势查询" />
            : initializing || seriesLoading ? <Loading>正在加载资产序列…</Loading>
            : !visiblePoints.length ? <div className="empty">{selected ? '当前资产没有可用观测值' : '请在资产目录中选择资产'}</div>
            : <Chart option={priceOption} label={`${selected?.name}历史走势`} />}
        </div>
        <div className="quote-foot">
          <span>{visiblePoints.length ? `${visiblePoints[0].date} — ${lastDate} · ${visiblePoints.length} 个观测值` : '不同资产保留原始交易日历'}</span>
          <button className="text-button" disabled={!visiblePoints.length} onClick={() => downloadCsv(`${workspace.selected_asset}-${workspace.visible_range}.csv`, [['date', 'value', 'field', 'unit'], ...visiblePoints.map(point => [point.date, point.value, currentSeries?.field, currentSeries?.unit])])}>
            <Icon name="download" />导出 CSV
          </button>
        </div>
      </section>
    </div>
    {latest && <div className="market-diagnostics">
      <section className="market-model">
        <div className="quote-heading">
          <h2>全市场状态 <small>{latest.date}</small></h2>
          <button className="text-button" onClick={() => onNavigate('regimes')}>查看分析 <Icon name="arrow" /></button>
        </div>
        <div className="market-readings">
          <div><span>当前市场状态</span><strong>{latest.label}</strong></div>
          <div><span>{confidenceLabel}</span><strong>{percent(latest.confidence, 1)}</strong></div>
          <div><span>年化波动率 · 20 日</span><strong>{percent(latest.features.volatility)}</strong></div>
          <div><span>中期动量 · 60 日</span><strong className={tone(latest.features.momentum)}>{percent(latest.features.momentum)}</strong></div>
        </div>
        <div className="market-model-info">
          <span>训练截止 {latest.trained_through}</span>
          <span>模型 <code>{latest.model_version}</code></span>
        </div>
        <p>{confidenceHint}</p>
      </section>
      <section className="market-factors">
        <div className="quote-heading">
          <h2>状态诊断</h2>
          <button className="text-button" onClick={() => onNavigate('features')}>深入探索特征 <Icon name="arrow" /></button>
        </div>
        {latest.contributions.length ? <div className="market-bars">{latest.contributions.map(item =>
          <div key={item.feature}>
            <span>{featureNames[item.feature] ?? item.feature}</span>
            <div className="bar"><i style={{ width: `${Math.min(100, Math.abs(item.standardized ?? 0) * 35)}%` }} /></div>
            <b>{item.standardized == null ? '—' : `${numeric(item.standardized)}σ`}</b>
          </div>
        )}</div> : <div className="empty">当前状态没有可用的特征贡献</div>}
        <p>特征贡献表示相对训练窗口的标准化偏离，不代表因果关系。</p>
      </section>
      <section className="market-signals">
        <div className="quote-heading">
          <h2>近期风险信号 <small>{episodes.episode_count} 个区间 · {episodes.raw_alert_count} 条逐日记录</small></h2>
          <button className="text-button" onClick={() => onNavigate('alerts')}>全部预警 <Icon name="arrow" /></button>
        </div>
        <EpisodeList episodes={episodes.episodes} limit={5} priorityFirst />
        <div className="quote-foot">
          <span>同规则连续状态日已合并；最多展示最近 5 个区间，逐日记录在预警中心展开。</span>
          <div>
            <button className="text-button" onClick={() => onNavigate('alerts')}>查看证据 <Icon name="arrow" /></button>
            {canReplay && <button onClick={() => onNavigate('replay')}><Icon name="replay" />打开历史回放</button>}
          </div>
        </div>
      </section>
    </div>}
  </div>
}
