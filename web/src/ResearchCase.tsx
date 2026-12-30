import { useEffect, useState } from 'react'
import { api } from './api'
import { useAuth } from './Auth'
import { numeric, percent } from './format'
import { alertLevelNames, featureNames, ruleNames } from './labels'
import Icon from './Icon'
import { alertReviewUrl, ErrorMessage, Loading } from './ui'
import type { Alert, ResearchCase } from './types'
import './alert-review.css'

const contextNames: Record<string, string> = { calendar: '经济日历', publication: '公众号文章', news: '新闻', indicator: '宏观指标', research: '研究摘要', social: '社交媒体' }

function featureValue(feature: string, value: number | null) {
  if (value === null) return '—'
  if (feature === 'sample_count') return numeric(value, 0)
  if (feature === 'correlation') return numeric(value, 4)
  return percent(value, 3)
}

function deltaValue(feature: string, value: number | null) {
  if (value === null) return '—'
  const sign = value > 0 ? '+' : ''
  if (feature === 'sample_count') return `${sign}${numeric(value, 0)}`
  if (feature === 'correlation') return `${sign}${numeric(value, 4)}`
  return `${sign}${(value * 100).toFixed(3)}%`
}

type EventKey = Pick<Alert, 'date' | 'rule'>
const eventKey = ({ rule, date }: EventKey) => `${rule}/${date}`
const eventLabel = ({ rule, date }: EventKey) => `${date} · ${ruleNames[rule] ?? rule}`

function selectionFromHash() {
  const query = new URLSearchParams(window.location.hash.split('?')[1])
  if (!query.has('rule') && !query.has('date')) return 'latest'
  const rule = query.get('rule') ?? ''
  const date = query.get('date') ?? ''
  if (query.getAll('rule').length !== 1 || query.getAll('date').length !== 1 ||
    !Object.hasOwn(ruleNames, rule) || !/^\d{4}-\d{2}-\d{2}$/.test(date) ||
    !Number.isFinite(Date.parse(date)) || new Date(date).toISOString().slice(0, 10) !== date) return ''
  return eventKey({ rule, date })
}

export default function ResearchCase() {
  const { user } = useAuth()
  if (!user.domains.includes('market') || !user.assets.includes('*')) return <ErrorMessage message="预警复盘需要市场分析和全部资产权限。" />
  return <ReviewWorkspace canReplay={user.domains.includes('catalog')} />
}

function ReviewWorkspace({ canReplay }: { canReplay: boolean }) {
  const [selection, setSelection] = useState(selectionFromHash)
  const [alerts, setAlerts] = useState<Alert[]>([])
  const [listError, setListError] = useState('')
  const [listAttempt, setListAttempt] = useState(0)
  useEffect(() => {
    const sync = () => {
      if (window.location.hash.split('?')[0] === '#/case') setSelection(selectionFromHash())
    }
    window.addEventListener('hashchange', sync)
    return () => window.removeEventListener('hashchange', sync)
  }, [])
  useEffect(() => {
    const controller = new AbortController()
    setListError('')
    api<Alert[]>('/api/alerts?limit=100', controller.signal)
      .then(rows => { if (!controller.signal.aborted) setAlerts(rows) })
      .catch(() => { if (!controller.signal.aborted) setListError('近期预警列表暂不可用') })
    return () => controller.abort()
  }, [listAttempt])

  const options = new Map(alerts.map(alert => [eventKey(alert), eventLabel(alert)]))
  if (selection && selection !== 'latest' && !options.has(selection)) {
    const [rule, date] = selection.split('/')
    options.set(selection, eventLabel({ rule, date }))
  }
  function choose(key: string) {
    const [rule, date] = key.split('/')
    window.location.hash = key === 'latest' ? '#/case' : alertReviewUrl({ rule, date })
    setSelection(key)
  }
  return <div className="alert-review">
    <div className="review-toolbar">
      <label>预警事件
        <select aria-label="选择预警事件" value={selection} onChange={event => choose(event.target.value)}>
          {!selection && <option value="" disabled>预警链接无效</option>}
          <option value="latest">最近预警 · 状态切换优先</option>
          {Array.from(options, ([key, label]) => <option key={key} value={key}>{label}</option>)}
        </select>
      </label>
      <a href="#/alerts">返回预警列表</a>
    </div>
    {listError && <ErrorMessage message={listError} onRetry={() => setListAttempt(value => value + 1)} retryLabel="重试预警列表" />}
    {selection
      ? <ReviewEvent key={selection} selection={selection} canReplay={canReplay} />
      : <ErrorMessage message="预警链接中的日期或规则无效。" />}
  </div>
}

function ReviewEvent({ selection, canReplay }: { selection: string; canReplay: boolean }) {
  const [item, setItem] = useState<ResearchCase | null>(null)
  const [error, setError] = useState('')
  const [attempt, setAttempt] = useState(0)
  useEffect(() => {
    const controller = new AbortController()
    setError('')
    api<ResearchCase>(`/api/research/cases/${selection}`, controller.signal)
      .then(result => {
        if (controller.signal.aborted) return
        const { evidence, event_time: date } = result
        if ((selection !== 'latest' && eventKey(evidence.alert) !== selection) ||
          evidence.alert.rule !== evidence.rule || evidence.alert.date !== date || evidence.event_time !== date ||
          evidence.state.date !== date || evidence.state.trained_through >= date ||
          (evidence.previous_state && evidence.previous_state.date >= date)) {
          setError('预警与状态证据不一致，请重新获取。')
          return
        }
        setItem(result)
      })
      .catch(reason => { if (!controller.signal.aborted) setError(reason instanceof Error ? reason.message : '复盘暂不可用') })
    return () => controller.abort()
  }, [selection, attempt])
  if (!item) return error
    ? <ErrorMessage message={error} onRetry={() => setAttempt(value => value + 1)} retryLabel="重新读取预警" />
    : <Loading>正在加载预警证据…</Loading>

  const { evidence, replay, conclusion } = item
  const { alert, previous_state: previous, state, context } = evidence
  const measure = evidence.rule === 'HIGH_CORRELATION' ? 'correlation' : 'volatility'
  const cutoff = previous?.date
  const replayValid = replay.start_date === (cutoff ?? item.event_time) && replay.end_date === item.event_time
  return <>
    <section className="review-overview">
      <div className="review-heading">
        <h2>{alert.title}</h2><span>{item.event_time}</span>
        <small className={`alert-level ${alert.level}`}>{alertLevelNames[alert.level] ?? alert.level}</small>
        {canReplay && replayValid && <a href={`#/replay?start=${replay.start_date}&end=${replay.end_date}&mode=local`}>前往历史回放 <Icon name="arrow" /></a>}
      </div>
      <p>{conclusion.observation}</p>
      <dl className="review-status">
        <div><dt>前一状态日 · {cutoff ?? '暂无'}</dt><dd>{previous?.label ?? '—'}</dd></div>
        <div><dt>预警日 · {item.event_time}</dt><dd>{state.label}</dd></div>
        {evidence.rule !== 'REGIME_CHANGE' && <>
          <div><dt>实际值</dt><dd>{featureValue(measure, alert.value ?? null)}</dd></div>
          <div><dt>触发阈值</dt><dd>{featureValue(measure, alert.threshold ?? null)}</dd></div>
        </>}
      </dl>
      {!canReplay && <p className="method-note">当前账号没有历史回放权限。</p>}
      {canReplay && !replayValid && <p role="alert">回放日期与预警不一致，暂不可用。</p>}
    </section>
    <div className="review-comparison">
      <section>
        <h2>特征对照</h2>
        <div className="table-wrap">
          <table className="case-feature-table">
            <thead><tr><th>特征</th><th>前一状态日</th><th>预警日</th><th>变化量</th></tr></thead>
            <tbody>{item.feature_changes.map(change => <tr key={change.feature}>
              <td>{featureNames[change.feature] ?? change.feature}</td>
              <td>{featureValue(change.feature, change.previous)}</td>
              <td>{featureValue(change.feature, change.current)}</td>
              <td>{deltaValue(change.feature, change.delta)}</td>
            </tr>)}</tbody>
          </table>
        </div>
        <p className="review-coverage"><strong>覆盖提示</strong>{conclusion.coverage_note}</p>
      </section>
      <section>
        <h2>统计证据</h2>
        <dl className="replay-facts">
          <div><dt>预警规则</dt><dd>{ruleNames[evidence.rule] ?? evidence.rule}</dd></div>
          <div><dt>规则版本</dt><dd>{evidence.rule_version}</dd></div>
          <div><dt>此前状态日</dt><dd>{evidence.history_days}</dd></div>
          <div><dt>训练数据截至</dt><dd>{state.trained_through}</dd></div>
          <div><dt>模型版本</dt><dd>{state.model_version}</dd></div>
        </dl>
        <p className="review-limitations">{conclusion.limitations}</p>
      </section>
    </div>
    {context && <section className="review-background">
      <h2>公开背景{cutoff && ` · ${cutoff}`}</h2>
      {cutoff && context.cutoff_date === cutoff ? <>
        <p>{context.description}</p>
        {context.sources.map(source => {
          const records = source.items.filter(record => record.source_date === cutoff && record.kind === source.kind)
          return <section key={source.kind}>
            <h3>{contextNames[source.kind] ?? source.kind}
              <small>{source.status === 'unavailable' ? '暂不可用' : source.total === null ? '数量未知' : `共 ${source.total} 条`}</small>
            </h3>
            {records.map(record => <article key={record.record_id}>
              <strong>{record.title}</strong>
              <small>{record.source_date}{record.source_time ? ` ${record.source_time}` : ''} · {record.time_basis}</small>
            </article>)}
            {source.status === 'ok' && !records.length && <p>该日暂无可用记录。</p>}
          </section>
        })}
        <details><summary>未纳入的来源</summary>{context.excluded.map(excluded =>
          <p key={excluded.kind}><b>{contextNames[excluded.kind] ?? excluded.kind}</b> · {excluded.reason}</p>)}</details>
      </> : <p>没有可核对的前一状态日背景。</p>}
    </section>}
  </>
}
