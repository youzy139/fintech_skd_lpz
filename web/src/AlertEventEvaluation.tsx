import { useEffect, useRef, useState } from 'react'
import Icon from './Icon'
import { api } from './api'
import { numeric, percent } from './format'
import { ruleNames } from './labels'
import { ErrorMessage, Metric, Panel } from './ui'
import type { AlertEvaluationConfidenceInterval, AlertEvaluationRule, AlertEventEvaluationReport } from './types'

const rules: AlertEvaluationRule[] = ['HIGH_VOLATILITY', 'HIGH_CORRELATION', 'REGIME_CHANGE']
const eventTemplate = JSON.stringify([{
  event_id: 'draft-example-001',
  category: '请填写事件类别',
  event_date: '2024-01-02',
  applicable_rules: ['HIGH_VOLATILITY'],
  published_at: '2024-01-02T09:00:00+08:00',
  timezone: 'Asia/Shanghai',
  window_start: '2024-01-01',
  window_end: '2024-01-31',
  source_url: 'https://example.com/请替换为真实来源',
  source_title: '请填写可复核来源标题',
  retrieved_at: '2024-02-01T09:00:00+08:00',
  annotator: '请填写标注人',
  reviewer: '请填写独立复核人',
  review_status: 'draft',
  asset_scope: ['SPX.GI'],
  relevance: '请说明事件与适用规则的关系',
  uncertainty: '请记录覆盖范围与不确定性',
  partition: 'development',
}], null, 2)

function intervalText(interval: AlertEvaluationConfidenceInterval) {
  return interval.lower === null || interval.upper === null ? '—' : `${percent(interval.lower)} ～ ${percent(interval.upper)}`
}

function downloadReport(report: AlertEventEvaluationReport) {
  const url = URL.createObjectURL(new Blob([JSON.stringify(report, null, 2)], { type: 'application/json;charset=utf-8' }))
  const anchor = document.createElement('a')
  anchor.href = url
  anchor.download = `${report.evaluation_id}.json`
  anchor.click()
  setTimeout(() => URL.revokeObjectURL(url), 1000)
}

export default function AlertEventEvaluation() {
  const [annotationVersion, setAnnotationVersion] = useState('')
  const [eventText, setEventText] = useState(eventTemplate)
  const [report, setReport] = useState<AlertEventEvaluationReport | null>(null)
  const [error, setError] = useState('')
  const [running, setRunning] = useState(false)
  const controllerRef = useRef<AbortController | null>(null)
  useEffect(() => () => controllerRef.current?.abort(), [])

  async function runEvaluation(event: React.FormEvent) {
    event.preventDefault()
    setError('')
    if (!annotationVersion.trim()) {
      setReport(null)
      setError('请填写标注版本，确保报告能追溯到具体事件集。')
      return
    }
    let events: unknown
    try {
      events = JSON.parse(eventText)
    } catch {
      setReport(null)
      setError('事件集不是有效 JSON，请检查逗号、引号和括号。')
      return
    }
    if (!Array.isArray(events) || events.length === 0) {
      setReport(null)
      setError('事件集必须是至少包含 1 个事件的 JSON 数组。')
      return
    }
    controllerRef.current?.abort()
    const controller = new AbortController()
    controllerRef.current = controller
    setRunning(true)
    try {
      const result = await api<AlertEventEvaluationReport>('/api/regimes/evaluation/alerts', controller.signal, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ annotation_version: annotationVersion.trim(), events }),
      })
      if (!controller.signal.aborted) setReport(result)
    } catch (reason) {
      if (!controller.signal.aborted) {
        setReport(null)
        setError(reason instanceof Error ? reason.message : '事件评估暂不可用')
      }
    } finally {
      if (!controller.signal.aborted) setRunning(false)
    }
  }

  function invalidateReport() {
    controllerRef.current?.abort()
    setRunning(false)
    setReport(null)
    setError('')
  }

  return <>
    <Panel title="已复核事件集评估" subtitle="alert-event-evaluation-v1 · 主窗口 ±5 状态日 · 协议草案" action={report && <button className="text-button" onClick={() => downloadReport(report)}><Icon name="download" />导出评估 JSON</button>}>
      <div className="coverage-note"><strong>只评估调用方提供的真实复核事件，不自动生成金融标签。</strong><p>模板默认为 draft，不会进入指标。只有 approved、字段完整且标注人与复核人不同的事件才参与计算；±N 窗口结果称为事件关联，不称为纯预测准确率。</p></div>
      <form className="alert-evaluation-form" onSubmit={runEvaluation}>
        <label>标注版本<input aria-label="标注版本" value={annotationVersion} maxLength={128} placeholder="例如：team-review-2026-01" onChange={event => { setAnnotationVersion(event.target.value); invalidateReport() }} /></label>
        <label>事件集 JSON<textarea aria-label="事件集 JSON" value={eventText} rows={16} spellCheck={false} onChange={event => { setEventText(event.target.value); invalidateReport() }} /></label>
        <div className="evaluation-form-actions"><button type="submit" disabled={running}>{running ? '正在评估…' : '运行事件评估'}</button><span>单次 1～200 个事件；提交内容只用于本次计算，不写入行情、规则或回放。</span></div>
      </form>
      {error && <ErrorMessage message={error} />}
    </Panel>

    {report && <>
      <div className="metrics four">
        <Metric label="复核通过事件" value={<>{report.event_set.approved_count}<em>项</em></>} detail={`提交 ${report.event_set.submitted_count} 项 · 排除 ${report.event_set.excluded_count} 项`} featured />
        <Metric label="评估状态日" value={report.state_days.count.toLocaleString()} detail={`${report.state_days.first ?? '—'} ～ ${report.state_days.last ?? '—'}`} />
        <Metric label="主匹配窗口" value={`±${report.primary.window_state_days}`} detail="状态日 · 敏感性完整保留 ±1 / ±10" />
        <Metric label="固定间隔基线" value={`${report.baseline.fixed_interval_state_days} 日`} detail="仅用于对照，不是金融模型" />
      </div>

      <Panel title="主评估：按规则" subtitle={`${report.event_set.annotation_version} · Wilson score 95% 区间 · 空分母显示缺失`} className="table-panel">
        <div className="table-wrap"><table className="alert-evaluation-table"><thead><tr><th>规则</th><th>原始预警</th><th>Episode</th><th>适用事件</th><th>关联事件</th><th>事件召回率</th><th>召回率 95% 区间</th><th>Episode 关联比例</th><th>未关联 Episode</th></tr></thead><tbody>{rules.map(rule => { const result = report.primary.rules[rule]; return <tr key={rule}><td>{ruleNames[rule]}<small className="table-subtitle">{rule}</small></td><td>{result.raw_daily_alert_count}</td><td>{result.episode_count}</td><td>{result.event_count}</td><td>{result.matched_event_count}</td><td>{percent(result.event_recall)}</td><td>{intervalText(result.confidence_intervals.event_recall)}</td><td>{percent(result.episode_precision)}</td><td>{result.unassociated_episode_count}<small className="table-subtitle">{numeric(result.unassociated_episodes_per_100_state_days)} / 100 状态日</small></td></tr> })}</tbody></table></div>
        <p className="method-note">Episode 关联比例不等于无误报；只有事件集覆盖充分且类别适用时，才能进一步解释未关联 Episode。</p>
      </Panel>

      <Panel title="窗口敏感性" subtitle="同时展示 ±1、±5、±10 状态日，不只保留较好结果" className="table-panel">
        <div className="table-wrap"><table><thead><tr><th>规则</th><th>窗口</th><th>适用事件</th><th>关联事件</th><th>事件召回率</th><th>召回率 95% 区间</th><th>Episode 关联比例</th></tr></thead><tbody>{rules.flatMap(rule => ([1, 5, 10] as const).map(window => { const result = window === 5 ? report.primary.rules[rule] : report.sensitivity[String(window) as '1' | '10'].rules[rule]; return <tr key={`${rule}-${window}`}><td>{ruleNames[rule]}</td><td>±{window} 状态日{window === 5 && <small className="table-subtitle">主窗口</small>}</td><td>{result.event_count}</td><td>{result.matched_event_count}</td><td>{percent(result.event_recall)}</td><td>{intervalText(result.confidence_intervals.event_recall)}</td><td>{percent(result.episode_precision)}</td></tr> }))}</tbody></table></div>
      </Panel>

      <Panel title="当前规则与基线对照" subtitle={report.baseline.description} className="table-panel">
        <div className="table-wrap"><table><thead><tr><th>规则</th><th>当前事件召回率</th><th>基线事件召回率</th><th>当前 Episode 关联比例</th><th>基线 Episode 关联比例</th><th>当前未关联 Episode</th><th>基线未关联 Episode</th></tr></thead><tbody>{rules.map(rule => { const current = report.primary.rules[rule]; const baseline = report.baseline.summary.rules[rule]; return <tr key={rule}><td>{ruleNames[rule]}</td><td>{percent(current.event_recall)}</td><td>{percent(baseline.event_recall)}</td><td>{percent(current.episode_precision)}</td><td>{percent(baseline.episode_precision)}</td><td>{current.unassociated_episode_count}</td><td>{baseline.unassociated_episode_count}</td></tr> })}</tbody></table></div>
        <p className="method-note">高波动和高相关基线沿用当前对应单指标规则；状态切换基线每 {report.baseline.fixed_interval_state_days} 个状态日提示一次。对照本身不证明改进。</p>
      </Panel>

      <Panel title="事件集、血缘与限制" subtitle={`${report.evaluation_id} · ${report.protocol_status}`}>
        <dl className="evaluation-facts"><div><dt>标注版本</dt><dd>{report.event_set.annotation_version}</dd></div><div><dt>事件分区</dt><dd>{Object.entries(report.event_set.partition_counts).map(([key, value]) => `${key}: ${value}`).join(' · ') || '—'}</dd></div><div><dt>规则版本</dt><dd>{report.rule_versions.join(' · ') || '—'}</dd></div><div><dt>模型版本</dt><dd>{report.model_versions.join(' · ') || '—'}</dd></div></dl>
        {report.event_set.excluded_events.length > 0 && <p className="method-note">未进入指标：{report.event_set.excluded_events.map(item => `${item.event_id}（${item.review_status ?? '未填写'}）`).join('、')}</p>}
        <p className="method-note">{report.event_set.review_boundary}</p>
        <details className="evaluation-lineage"><summary>查看输入与源码摘要</summary><dl className="contract-versions"><dt>输入版本</dt><dd>{report.lineage.input_version ?? '—'}</dd><dt>数据版本</dt><dd>{report.lineage.data_version ?? '—'}</dd><dt>特征版本</dt><dd>{report.lineage.feature_version ?? '—'}</dd><dt>训练截止日</dt><dd>{report.trained_through ?? '—'}</dd>{Object.entries(report.lineage.source_sha256 ?? {}).map(([name, digest]) => <div key={name}><dt>{name}</dt><dd>{digest}</dd></div>)}</dl></details>
        <ul className="evaluation-limitations">{report.limitations.map(item => <li key={item}>{item}</li>)}</ul>
      </Panel>
    </>}
  </>
}
