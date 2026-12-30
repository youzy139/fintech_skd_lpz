import { useCallback, useEffect, useRef, useState } from 'react'
import { api } from './api'
import { useAuth } from './Auth'
import { percent } from './format'
import Icon from './Icon'
import { alertLevelNames, alertLevelShort, ruleNames } from './labels'
import Pagination, { type PageSize } from './Pagination'
import { AlertList, ErrorMessage, Metric, Panel, alertReviewUrl } from './ui'
import type { Alert, AlertEpisodeCollection, AlertLevel, ReplayRegime } from './types'
import './alert-review.css'

type RuleSettings = { volatility_quantile: number; correlation_quantile: number; minimum_history: number; regime_change_enabled: boolean }
type RuleVersion = { version: string; settings: RuleSettings; created_at: string; created_by: string; active: boolean }
type Rules = { active: RuleVersion; versions: RuleVersion[] }
type ContextItem = { record_id: string; kind: string; title: string; source_path: string; source_date: string; source_time: string | null; source_timestamp: string | null; time_basis: string }
type ContextSource = { kind: string; status: string; total: number | null; items: ContextItem[] }
type EvidenceContext = { cutoff_date: string | null; status: string; description: string; sources: ContextSource[]; excluded: { kind: string; reason: string }[] }
type Evidence = { event_time: string; rule: string; rule_version: string; alert: Alert; state: ReplayRegime; previous_state: ReplayRegime | null; history_days: number; parameters: RuleSettings; evidence_links: { type: string; url: string }[]; context?: EvidenceContext }
const contextNames: Record<string, string> = { calendar: '经济日历', publication: '公众号文章', news: '新闻', indicator: '宏观指标', research: '研究摘要', social: '社交媒体' }

export default function AlertCenter({ episodes, onChanged }: { episodes: AlertEpisodeCollection; onChanged: () => void }) {
  const { user } = useAuth()
  const [rules, setRules] = useState<Rules | null>(null)
  const [form, setForm] = useState<RuleSettings | null>(null)
  const [filter, setFilter] = useState<'all' | AlertLevel>('all')
  const [expanded, setExpanded] = useState<string | null>(null)
  const [page, setPage] = useState(1)
  const [pageSize, setPageSize] = useState<PageSize>(20)
  const [selectedVersion, setSelectedVersion] = useState('')
  const [evidence, setEvidence] = useState<Evidence | null>(null)
  const [evidenceFor, setEvidenceFor] = useState<Alert | null>(null)
  const [evidenceError, setEvidenceError] = useState('')
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const [notice, setNotice] = useState('')
  const evidenceRequest = useRef(0)
  const evidenceTrigger = useRef<HTMLElement | null>(null)
  const drawerRef = useRef<HTMLElement | null>(null)
  const loadRules = useCallback(async () => {
    const result = await api<Rules>('/api/alert-rules')
    setRules(result); setForm(result.active.settings); setSelectedVersion(result.active.version)
  }, [])
  useEffect(() => { loadRules().catch(reason => setError(reason instanceof Error ? reason.message : '无法加载预警规则')) }, [loadRules])
  useEffect(() => {
    if (!evidenceFor) return
    const previousOverflow = document.body.style.overflow
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === 'Escape') closeEvidence()
      if (event.key !== 'Tab') return
      const focusable = drawerRef.current?.querySelectorAll<HTMLElement>('button:not(:disabled), a[href], input:not(:disabled), select:not(:disabled), [tabindex="0"]')
      if (!focusable?.length) return
      const first = focusable[0]; const last = focusable[focusable.length - 1]
      if (event.shiftKey && document.activeElement === first) { event.preventDefault(); last.focus() }
      else if (!event.shiftKey && document.activeElement === last) { event.preventDefault(); first.focus() }
    }
    document.body.style.overflow = 'hidden'
    document.addEventListener('keydown', onKeyDown)
    return () => { document.body.style.overflow = previousOverflow; document.removeEventListener('keydown', onKeyDown) }
  }, [evidenceFor])
  async function save() {
    if (!form) return
    setBusy(true); setError(''); setNotice('')
    try { const result = await api<RuleVersion>('/api/alert-rules', undefined, { method: 'PUT', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(form) }); await loadRules(); onChanged(); setNotice(`已启用 ${result.version}，当前历史预警已按此版本重新计算`) }
    catch (reason) { setError(reason instanceof Error ? reason.message : '规则保存失败') }
    finally { setBusy(false) }
  }
  async function activate() {
    if (!selectedVersion) return
    setBusy(true); setError(''); setNotice('')
    try { const result = await api<RuleVersion>(`/api/alert-rules/${selectedVersion}/activate`, undefined, { method: 'POST' }); await loadRules(); onChanged(); setNotice(`已恢复 ${result.version}`) }
    catch (reason) { setError(reason instanceof Error ? reason.message : '版本恢复失败') }
    finally { setBusy(false) }
  }
  async function showEvidence(alert: Alert, trigger?: HTMLElement) {
    const request = ++evidenceRequest.current
    evidenceTrigger.current = trigger ?? evidenceTrigger.current ?? document.activeElement as HTMLElement | null
    setEvidenceFor(alert); setEvidence(null); setEvidenceError(''); setBusy(true)
    try { const result = await api<Evidence>(`/api/alerts/${alert.rule}/${alert.date}`); if (request === evidenceRequest.current) setEvidence(result) }
    catch (reason) { if (request === evidenceRequest.current) setEvidenceError(reason instanceof Error ? reason.message : '证据加载失败') }
    finally { if (request === evidenceRequest.current) setBusy(false) }
  }
  function closeEvidence() {
    evidenceRequest.current += 1
    setEvidenceFor(null); setEvidence(null); setEvidenceError(''); setBusy(false)
    evidenceTrigger.current?.focus()
  }
  const filtered = filter === 'all' ? episodes.episodes : episodes.episodes.filter(item => item.level === filter)
  const pageCount = Math.max(1, Math.ceil(filtered.length / pageSize))
  const currentPage = Math.min(page, pageCount)
  const visible = filtered.slice((currentPage - 1) * pageSize, currentPage * pageSize)
  return <>
    <div className="metrics three">
      <Metric label="预警 episode" value={<>{episodes.episode_count}<em>个</em></>} detail={`由 ${episodes.raw_alert_count} 条逐日预警按同规则连续状态日合并`} />
      <Metric label="高级别 episode" value={episodes.episodes_by_level.high} detail={`中级别 ${episodes.episodes_by_level.medium} · 状态提示 ${episodes.episodes_by_level.info}`} featured />
      <Metric label="当前规则版本" value={<code>{rules?.active.version ?? '—'}</code>} detail={rules ? `由 ${rules.active.created_by} 创建` : '正在读取规则版本'} />
    </div>
    {error && <ErrorMessage message={error} />}{notice && <p className="notice" role="status">{notice}</p>}
    <div className="alert-workspace">
      <Panel title="预警 episode" subtitle={`同规则相邻状态日合并；已载入 ${episodes.episodes.length} / ${episodes.episode_count} 个，支持按页浏览并在“逐日记录”列展开原始预警`} className="table-panel" action={<select aria-label="预警级别" value={filter} onChange={event => { setFilter(event.target.value as 'all' | AlertLevel); setExpanded(null); setPage(1) }}><option value="all">全部级别</option><option value="high">高级别</option><option value="medium">中级别</option><option value="info">状态提示</option></select>}>
        {filtered.length ? <div className="table-wrap"><table className="alert-table episode-table">
          <thead><tr><th>级别</th><th>预警信号</th><th>连续区间</th><th>逐日记录</th><th>最新依据</th><th>操作</th></tr></thead>
          <tbody>{visible.flatMap((item, index) => {
            const open = expanded === item.episode_id
            const detailId = `episode-details-${index}`
            const row = <tr key={item.episode_id}>
              <td><span className={`alert-level ${item.level}`}>{alertLevelShort[item.level] ?? item.level}</span></td>
              <td><strong className="table-title">{item.title}</strong><small className="table-subtitle">{ruleNames[item.rule] ?? item.rule}</small></td>
              <td className="numeric" title={`${item.start_date} 至 ${item.end_date}`}>{item.start_date === item.end_date ? item.start_date : `${item.start_date} ～ ${item.end_date}`}</td>
              <td className="episode-count-cell">{item.alert_count > 1
                ? <button className="episode-disclosure" aria-expanded={open} aria-controls={detailId} onClick={() => setExpanded(open ? null : item.episode_id)}><Icon name={open ? 'down' : 'right'} />{open ? '收起记录' : `查看 ${item.alert_count} 日`}</button>
                : <span className="episode-single">1 个状态日</span>}</td>
              <td className="alert-evidence-cell">{item.latest_alert.evidence}</td>
              <td className="alert-row-actions">
                <button className="text-button" onClick={event => void showEvidence(item.latest_alert, event.currentTarget)}>查看证据</button>
                <a href={alertReviewUrl(item.latest_alert)} title={`复盘 ${item.end_date} 的最近一次触发`}>复盘</a>
              </td>
            </tr>
            if (!open) return [row]
            return [row, <tr className="episode-details-row" id={detailId} key={`${item.episode_id}-details`}><td colSpan={6}>
              <div className="episode-details">
                <p>区间 {item.start_date} 至 {item.end_date}，连续 {item.alert_count} 个状态日，同属“{ruleNames[item.rule] ?? item.rule}”。以下为原始逐日预警，按最近日期优先排列；聚合不删除证据。</p>
                <AlertList alerts={[...item.alerts].reverse()} compact review onEvidence={(alert, trigger) => void showEvidence(alert, trigger)} />
              </div>
            </td></tr>]
          })}</tbody>
        </table>
        <Pagination name="预警" page={currentPage} pageSize={pageSize} total={filtered.length}
          onPageChange={next => { setPage(next); setExpanded(null) }}
          onPageSizeChange={size => { setPageSize(size); setPage(1); setExpanded(null) }} />
        </div> : <div className="empty">当前级别下暂无预警 episode</div>}
        {episodes.limitations?.length ? <p className="method-note">{episodes.limitations.join(' ')}</p> : null}
      </Panel>
      <Panel title="确定性预警规则" subtitle="阈值只影响预警，不改变市场状态模型" className="rules-panel">
        {form && <div className="rule-form"><label>波动率历史分位<input aria-label="波动率历史分位" type="number" min={50} max={99} step={1} disabled={user.role !== 'admin' || busy} value={form.volatility_quantile * 100} onChange={event => setForm({ ...form, volatility_quantile: Number(event.target.value) / 100 })} /></label><label>相关性历史分位<input aria-label="相关性历史分位" type="number" min={50} max={99} step={1} disabled={user.role !== 'admin' || busy} value={form.correlation_quantile * 100} onChange={event => setForm({ ...form, correlation_quantile: Number(event.target.value) / 100 })} /></label><label>最少历史状态日<input aria-label="最少历史状态日" type="number" min={10} max={1000} disabled={user.role !== 'admin' || busy} value={form.minimum_history} onChange={event => setForm({ ...form, minimum_history: Number(event.target.value) })} /></label><label className="check-label"><input type="checkbox" disabled={user.role !== 'admin' || busy} checked={form.regime_change_enabled} onChange={event => setForm({ ...form, regime_change_enabled: event.target.checked })} />启用状态切换提示</label>{user.role === 'admin' && <button disabled={busy} onClick={() => void save()}>保存并启用新版本</button>}</div>}
        {rules && <div className="rule-form version-form"><label>历史规则版本<select aria-label="历史规则版本" value={selectedVersion} onChange={event => setSelectedVersion(event.target.value)}>{rules.versions.map(item => <option key={item.version} value={item.version}>{item.version} · {item.created_by}{item.active ? ' · 当前' : ''}</option>)}</select></label>{user.role === 'admin' && <button disabled={busy || selectedVersion === rules.active.version} onClick={() => void activate()}>恢复所选版本</button>}</div>}
        <p className="method-note">保存后重新计算当前历史预警视图，不改写已保存的回放结果。{user.role !== 'admin' && '当前账号只读，不能修改或恢复规则。'}高波动为高级别，相关性异常为中级别，状态切换只是状态提示。</p>
      </Panel>
    </div>
    {evidenceFor && <div className="evidence-backdrop" onMouseDown={event => { if (event.target === event.currentTarget) closeEvidence() }}>
      <aside ref={drawerRef} className="evidence-drawer" role="dialog" aria-modal="true" aria-labelledby="evidence-drawer-title">
        <div className="evidence-drawer-head"><div><p className="eyebrow">ALERT EVIDENCE</p><h2 id="evidence-drawer-title">{evidenceFor.title} · 证据</h2><p>{evidenceFor.date}{evidence && ` · ${evidence.rule_version}`}</p></div><button autoFocus aria-label="关闭证据抽屉" onClick={closeEvidence}>关闭</button></div>
        <div className="evidence-drawer-body">
          {busy && <p role="status">正在加载证据…</p>}
          {evidenceError && <ErrorMessage message={evidenceError} onRetry={() => void showEvidence(evidenceFor)} />}
          {evidence && <>
            <div className="evidence-summary"><span className={`alert-level ${evidence.alert.level}`}>{alertLevelNames[evidence.alert.level] ?? evidence.alert.level}</span><strong>{ruleNames[evidence.rule] ?? evidence.rule}</strong><span>{evidence.event_time}</span></div>
            <dl className="replay-facts"><div><dt>实际值</dt><dd>{evidence.rule === 'HIGH_CORRELATION' ? evidence.alert.value?.toFixed(3) ?? '—' : percent(evidence.alert.value)}</dd></div><div><dt>触发阈值</dt><dd>{evidence.rule === 'HIGH_CORRELATION' ? evidence.alert.threshold?.toFixed(3) ?? '—' : percent(evidence.alert.threshold)}</dd></div><div><dt>当日状态</dt><dd>{evidence.state.label}</dd></div><div><dt>前一状态</dt><dd>{evidence.previous_state?.label ?? '—'}</dd></div><div><dt>此前状态日</dt><dd>{evidence.history_days}</dd></div><div><dt>模型版本</dt><dd>{evidence.state.model_version}</dd></div><div><dt>训练数据截至</dt><dd>{evidence.state.trained_through}</dd></div></dl>
            <p className="method-note">贡献值和分位阈值是统计证据，不代表因果关系。</p>
            {evidence.context && <div className="context-evidence"><h3>截至前一状态日的公开背景 {evidence.context.cutoff_date && `· ${evidence.context.cutoff_date}`}</h3><p>{evidence.context.description}</p>{evidence.context.sources.map(source => <section key={source.kind}><h4>{contextNames[source.kind] ?? source.kind}<small>{source.status === 'unavailable' ? '暂不可用' : `共 ${source.total ?? 0} 条，最多展示 6 条`}</small></h4>{source.items.map(item => <article key={item.record_id}><strong>{item.title}</strong><small>{item.source_date}{item.source_time ? ` ${item.source_time}` : ''} · {item.time_basis}</small></article>)}{source.status === 'ok' && !source.items.length && <p>该日没有已入库记录。</p>}</section>)}<details><summary>未进入证据链的数据与时间原因</summary>{evidence.context.excluded.map(item => <p key={item.kind}><b>{contextNames[item.kind] ?? item.kind}</b>：{item.reason}</p>)}</details></div>}
            {evidence.evidence_links.map(link => <a key={link.url} href={link.url} target="_blank" rel="noreferrer">查看当日原始状态 API</a>)}
          </>}
        </div>
      </aside>
    </div>}
  </>
}
