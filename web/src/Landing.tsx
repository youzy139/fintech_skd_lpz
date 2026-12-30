import { useEffect, useId, useMemo, useState } from 'react'
import type { EChartsOption } from 'echarts'
import { api } from './api'
import Chart from './Chart'
import Icon from './Icon'
import { numeric, percent } from './format'
import { alertLevelRank, alertLevelShort, confidenceFormula, confidenceHint, confidenceLabel } from './labels'
import { ErrorMessage, Loading } from './ui'
import type { Page } from './navigation'
import type { AlertEpisodeCollection, Asset, AssetSeries, HomeSummary } from './types'
import './landing.css'

const benchmarks = ['000300.SH', '399006.SZ', '000905.SH', '000688.SH', 'HSI.HI', 'SPX.GI']
const ranges = [20, 60, 120, 250, 500]
type Quote = { asset: Asset; points: AssetSeries['points'] }
type Navigate = (page: Page) => void
type Snapshot = { summary?: HomeSummary; episodes?: AlertEpisodeCollection; quotes: Quote[]; failures: string[] }

async function loadSnapshot(signal: AbortSignal): Promise<Snapshot> {
  const [summary, episodes, assets] = await Promise.allSettled([
    api<HomeSummary>('/api/home/summary', signal),
    api<AlertEpisodeCollection>('/api/alerts/episodes?limit=1000', signal),
    api<Asset[]>('/api/assets', signal),
  ])
  const failures: string[] = []
  if (summary.status === 'rejected') failures.push('市场状态')
  if (episodes.status === 'rejected') failures.push('风险动态')
  const choices = assets.status === 'fulfilled' ? assets.value.filter(a => a.field === 'close') : []
  const rank = (code: string) => benchmarks.includes(code) ? benchmarks.indexOf(code) : benchmarks.length
  const selected = choices.sort((a, b) => rank(a.code) - rank(b.code)).slice(0, 5)
  if (!selected.length) failures.push('收盘行情')
  const results = await Promise.allSettled(selected.map(async asset => {
    const data = await api<AssetSeries>(`/api/assets/${encodeURIComponent(asset.code)}/series?limit=500`, signal)
    if (!data.points.length) throw new Error('无历史记录')
    return { asset, points: data.points }
  }))
  const quotes = results.flatMap((result, i) => {
    if (result.status === 'fulfilled') return [result.value]
    failures.push(selected[i].name)
    return []
  })
  return { summary: summary.status === 'fulfilled' ? summary.value : undefined,
    episodes: episodes.status === 'fulfilled' ? episodes.value : undefined, quotes, failures }
}

function change(points: Quote['points'], days: number) {
  const prev = points.at(-days - 1)?.value
  const last = points.at(-1)?.value
  if (prev === undefined || last === undefined || prev <= 0 || last <= 0) return null
  return (last - prev) / prev
}

const signed = (val: number | null, ratio = true) => val === null ? '—' : (val > 0 ? '+' : '') + (ratio ? percent(val) : numeric(val))
const tone = (val: number | null) => val === null || val === 0 ? '' : val > 0 ? 'positive' : 'negative'

function Sparkline({ points }: Pick<Quote, 'points'>) {
  const id = useId().replace(/:/g, '')
  const values = points.slice(-30).map(p => p.value)
  if (values.length < 2) return null
  const low = Math.min(...values)
  const step = 32 / (Math.max(...values) - low || 1)
  const path = values.map((v, i) => `${i ? 'L' : 'M'}${i * 100 / (values.length - 1)} ${36 - (v - low) * step}`).join(' ')
  return <svg className="mini-trend" aria-hidden="true" viewBox="0 0 100 42" preserveAspectRatio="none">
    <defs><linearGradient id={id} x2="0" y2="1"><stop stopColor="currentColor" stopOpacity=".24" /><stop offset="1" stopColor="currentColor" stopOpacity="0" /></linearGradient></defs>
    <path d={path + ' V42 H0 Z'} fill={`url(#${id})`} />
    <path d={path} vectorEffect="non-scaling-stroke" stroke="currentColor" strokeWidth="1.6" fill="none" />
  </svg>
}

function PriceHistory({ quote }: { quote: Quote }) {
  const [range, setRange] = useState(120)
  const [average, setAverage] = useState(true)
  const { asset, points } = quote
  const last = points.at(-1)!
  const movement = change(points, 1)
  const delta = points.length > 1 ? last.value - points.at(-2)!.value : null
  const shown = points.slice(-range)
  const option = useMemo<EChartsOption>(() => {
    const window = points.slice(-range)
    const color = '#276cda'
    const ma = points.map((_, i) => i < 19 ? null : Number((points.slice(i - 19, i + 1).reduce((s, p) => s + p.value, 0) / 20).toFixed(2)))
    return {
      animation: false,
      grid: { left: 8, right: 22, top: 18, bottom: 8, containLabel: true },
      tooltip: { trigger: 'axis', confine: true, valueFormatter: n => typeof n === 'number' ? numeric(n) : '—',
        axisPointer: { type: 'cross', label: { backgroundColor: '#344258' } } },
      xAxis: { type: 'category', data: window.map(p => p.date), boundaryGap: false, axisTick: { show: false },
        axisLine: { lineStyle: { color: '#dce2eb' } }, axisLabel: { hideOverlap: true, margin: 13, color: '#697a94', formatter: (v: string) => v.slice(range > 250 ? 2 : 5) } },
      yAxis: { type: 'value', scale: true, splitNumber: 5, axisLabel: { color: '#697a94' },
        splitLine: { lineStyle: { type: 'dashed', color: '#e3e9f1' } } },
      series: [{ type: 'line', name: '收盘价', showSymbol: window.length === 1, symbol: 'circle', symbolSize: 6,
        data: window.map(p => p.value), itemStyle: { color }, lineStyle: { color, width: 2 },
        areaStyle: { color: { type: 'linear', x: 0, y: 0, x2: 0, y2: 1, colorStops: [{ offset: 0, color: '#4289f151' }, { offset: 1, color: '#4289f102' }] } },
      }, { type: 'line', name: 'MA20', data: average ? ma.slice(-range) : [], showSymbol: false, itemStyle: { color: '#e49321' }, lineStyle: { width: 1.6 } }],
    }
  }, [points, range, average])
  const values = shown.map(p => p.value)
  return <section className="desk-panel price-history">
    <div className="desk-head">
      <div className="desk-quote-title"><h2>{asset.name}</h2><span>{asset.code}</span></div>
      <div className="periods" role="group" aria-label="行情区间">{ranges.map(days =>
        <button key={days} aria-pressed={range === days} onClick={() => setRange(days)}>{days}日</button>)}</div>
    </div>
    <div className="price-line">
      <div className={tone(movement)}><strong>{numeric(last.value)}</strong><b>{signed(delta, false)}</b><b>{signed(movement)}</b></div>
      <time>{last.date} 收盘</time>
    </div>
    <div className="chart-key"><span>收盘价</span><button title="显示或隐藏 20 日收盘均线" aria-pressed={average} onClick={() => setAverage(!average)}>MA20</button></div>
    <Chart option={option} label={`${asset.name}近${shown.length}个交易日收盘走势`} />
    <dl className="price-stats">{[
      ['前收盘', numeric(points.at(-2)?.value)], ['区间最高收盘', numeric(Math.max(...values))],
      ['区间最低收盘', numeric(Math.min(...values))], ['区间涨跌幅', signed(shown.length < 2 ? null : change(shown, shown.length - 1))],
    ].map(([key, value]) => <div key={key}><dt>{key}</dt><dd>{value}</dd></div>)}</dl>
  </section>
}

function Signals({ snapshot, onNavigate }: { snapshot: Snapshot; onNavigate: Navigate }) {
  const latest = snapshot.summary?.latest
  const weight = latest?.confidence
  const riskEpisodes = [...(snapshot.episodes?.episodes ?? [])]
    .sort((left, right) => alertLevelRank[left.level] - alertLevelRank[right.level] || right.end_date.localeCompare(left.end_date) || right.start_date.localeCompare(left.start_date))
    .slice(0, 4)
  return <aside className="signals">
    <section className="desk-panel regime-snapshot">
      <div className="desk-head"><h2>市场状态</h2><button className="desk-link" onClick={() => onNavigate('regimes')}>状态分析<Icon name="right" /></button></div>
      {latest ? <>
        <div className="regime-today">
          <div><strong>{latest.label}</strong><time>观测日 {latest.date}</time></div>
          <div className="confidence-ring" title={confidenceFormula}>
            <svg width="94" height="52" viewBox="0 0 100 54" aria-hidden="true">
              <path d="M6 50a44 44 0 1 1 88 0" fill="none" stroke="#e8edf5" strokeWidth="8" />
              {weight != null && <path d="M6 50a44 44 0 1 1 88 0" fill="none" stroke="#3577de" strokeWidth="8" pathLength="100" strokeDasharray={`${weight * 100} 100`} />}
            </svg>
            <b>{percent(weight, 1)}</b><small>{confidenceLabel}</small>
          </div>
        </div>
        <dl>{[['年化波动率', percent(latest.features.volatility)], ['60日动量', percent(latest.features.momentum)], ['平均相关性', numeric(latest.features.correlation, 3)]].map(([title, value]) =>
          <div key={title}><dt>{title}</dt><dd>{value}</dd></div>)}</dl>
        <p className="confidence-note">{confidenceHint}</p>
      </> : <p className="empty">暂无市场状态</p>}
    </section>
    <section className="desk-panel risk-stream">
      <div className="desk-head"><h2>风险动态</h2><button className="desk-link" onClick={() => onNavigate('alerts')}>全部预警<Icon name="right" /></button></div>
      {riskEpisodes.length ? <ul>{riskEpisodes.map(episode =>
        <li key={episode.episode_id}><span className={episode.level === 'high' ? 'severe' : episode.level === 'info' ? 'info' : ''}>{alertLevelShort[episode.level]}</span>
          <b title={episode.title}>{episode.title}</b><time title={`${episode.start_date} 至 ${episode.end_date}`}>{episode.end_date}{episode.alert_count > 1 ? ` · ${episode.alert_count}日` : ''}</time></li>
      )}</ul> : <p className="empty">{snapshot.episodes ? '暂无历史预警' : '预警暂不可用'}</p>}
    </section>
  </aside>
}

export default function Landing({ onNavigate }: { onNavigate: Navigate }) {
  const [snapshot, setSnapshot] = useState<Snapshot>()
  const [selected, setSelected] = useState('')
  const [attempt, setAttempt] = useState(0)
  const [loading, setLoading] = useState(true)
  useEffect(() => {
    const controller = new AbortController()
    setLoading(true)
    void loadSnapshot(controller.signal).then(result => {
      if (!controller.signal.aborted) { setSnapshot(result); setLoading(false) }
    })
    return () => controller.abort()
  }, [attempt])
  const quote = snapshot?.quotes.find(q => q.asset.code === selected) ?? snapshot?.quotes[0]
  const refresh = () => setAttempt(n => n + 1)
  return <div className="market-desk">
    <div className="desk-heading">
      <h1>市场行情</h1>
      <button className="desk-reload" onClick={refresh} disabled={loading} aria-label="刷新行情" title="刷新行情"><Icon name="refresh" /></button>
      <button className="to-research" onClick={() => onNavigate('overview')}>进入研究工作区<Icon name="arrow" /></button>
    </div>
    {!snapshot && <Loading>正在读取历史行情…</Loading>}
    {snapshot && <>
      {!!snapshot.failures.length && <ErrorMessage message={`${snapshot.failures.join('、')} 暂不可用`} onRetry={refresh} />}
      {quote && <section className="quote-strip" aria-label="重点行情">{snapshot.quotes.map(q => {
        const diff = change(q.points, 1)
        return <button key={q.asset.code} aria-pressed={quote === q} onClick={() => setSelected(q.asset.code)}>
          <span>{q.asset.name}<small>{q.asset.code}</small></span>
          <div className={tone(diff)}><strong>{numeric(q.points.at(-1)?.value)}</strong>
            <span>{signed(diff)}</span><Sparkline points={q.points} /></div>
        </button>
      })}</section>}
      <div className="desk-grid">{quote ? <PriceHistory quote={quote} /> : <div className="desk-panel empty">暂无收盘行情</div>}
        <Signals snapshot={snapshot} onNavigate={onNavigate} />
      </div>
      {quote && <section className="desk-panel market-comparison">
        <div className="desk-head"><h2>行情对比</h2><span>按各市场最近交易日计算</span></div>
        <div className="table-wrap"><table><thead><tr><th>名称 / 代码</th><th>收盘价</th><th>日涨跌幅</th><th>5日涨跌幅</th><th>20日涨跌幅</th><th>60日涨跌幅</th><th>交易日期</th></tr></thead>
          <tbody>{snapshot.quotes.map(q => <tr key={q.asset.code}><td>{q.asset.name}<small>{q.asset.code}</small></td><td>{numeric(q.points.at(-1)?.value)}</td>
            {[1, 5, 20, 60].map(days => <td className={tone(change(q.points, days))} key={days}>{signed(change(q.points, days))}</td>)}
            <td>{q.points.at(-1)?.date}</td></tr>)}</tbody>
        </table></div>
      </section>}
    </>}
  </div>
}
