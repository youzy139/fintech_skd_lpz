import Icon from './Icon'
import { alertLevelRank, alertLevelShort, ruleNames } from './labels'
import type { Alert, AlertEpisode } from './types'

export function Panel({ title, subtitle, children, action, className = '' }: { title: string; subtitle?: string; children: React.ReactNode; action?: React.ReactNode; className?: string }) {
  return <section className={`panel ${className}`}><div className="panel-head"><div><h2>{title}</h2>{subtitle && <p>{subtitle}</p>}</div>{action && <div className="panel-action">{action}</div>}</div><div className="panel-body">{children}</div></section>
}

export function Metric({ label, value, detail, icon, featured = false, tone = '' }: { label: string; value: React.ReactNode; detail?: React.ReactNode; icon?: string; featured?: boolean; tone?: string }) {
  return <div className={`metric ${featured ? 'featured' : ''}`}><span>{label}{icon && <Icon name={icon} />}</span><strong className={tone}>{value}</strong>{detail && <small>{detail}</small>}</div>
}

export function Loading({ children = '正在加载数据…' }: { children?: React.ReactNode }) {
  return <div className="page-loading" role="status"><span className="loader" />{children}</div>
}

export function ErrorMessage({ message, onRetry, retryLabel = '重试' }: { message: string; onRetry?: () => void; retryLabel?: string }) {
  return <div className="error" role="alert"><span>{message}</span>{onRetry && <button onClick={onRetry}>{retryLabel}</button>}</div>
}

export function alertReviewUrl({ date, rule }: Pick<Alert, 'date' | 'rule'>) {
  return `#/case?${new URLSearchParams({ rule, date })}`
}

export function AlertList({ alerts, onEvidence, compact = false, review = false }: {
  alerts: Alert[]
  onEvidence?: (alert: Alert, trigger: HTMLElement) => void
  compact?: boolean
  review?: boolean
}) {
  if (!alerts.length) return <div className="empty"><Icon name="alerts" /><p>当前查询范围内暂无预警</p></div>
  return <div className="table-wrap">
    <table className={`alert-table ${compact ? 'compact' : ''}`}>
      <thead><tr><th>级别</th><th>预警信号</th><th>触发依据</th><th>规则</th><th>事件日期</th>{(onEvidence || review) && <th>操作</th>}</tr></thead>
      <tbody>{alerts.map((item, index) => <tr key={`${item.date}-${item.rule}-${index}`}>
        <td><span className={`alert-level ${item.level}`}>{alertLevelShort[item.level] ?? item.level}</span></td>
        <td><strong className="table-title">{item.title}</strong></td>
        <td className="alert-evidence-cell">{item.evidence}</td>
        <td><span className="rule-label">{ruleNames[item.rule] ?? item.rule}</span>{!compact && <small className="table-subtitle">{item.rule_version ?? item.rule}</small>}</td>
        <td className="numeric">{item.date}</td>
        {(onEvidence || review) && <td className="alert-row-actions">
          {onEvidence && <button className="text-button" onClick={event => onEvidence(item, event.currentTarget)}>查看证据</button>}
          {review && <a href={alertReviewUrl(item)} title={`${item.date} · ${item.title}`}>复盘</a>}
        </td>}
      </tr>)}</tbody>
    </table>
  </div>
}

export function EpisodeList({ episodes, limit, priorityFirst = false }: { episodes: AlertEpisode[]; limit?: number; priorityFirst?: boolean }) {
  const ordered = priorityFirst
    ? [...episodes].sort((left, right) => alertLevelRank[left.level] - alertLevelRank[right.level] || right.end_date.localeCompare(left.end_date) || right.start_date.localeCompare(left.start_date))
    : episodes
  const shown = limit ? ordered.slice(0, limit) : ordered
  if (!shown.length) return <div className="empty"><Icon name="alerts" /><p>当前查询范围内暂无预警</p></div>
  return <div className="table-wrap">
    <table className="alert-table episode-table compact">
      <thead><tr><th>级别</th><th>预警信号</th><th>连续区间</th><th>聚合记录</th><th>最新依据</th></tr></thead>
      <tbody>{shown.map(item => <tr key={item.episode_id}>
        <td><span className={`alert-level ${item.level}`}>{alertLevelShort[item.level] ?? item.level}</span></td>
        <td><strong className="table-title">{item.title}</strong><small className="table-subtitle">{ruleNames[item.rule] ?? item.rule}</small></td>
        <td className="numeric" title={`${item.start_date} 至 ${item.end_date}`}>{item.start_date === item.end_date ? item.end_date : `${item.start_date} ～ ${item.end_date}`}</td>
        <td>{item.alert_count} 个状态日</td>
        <td className="alert-evidence-cell">{item.latest_alert.evidence}</td>
      </tr>)}</tbody>
    </table>
  </div>
}
