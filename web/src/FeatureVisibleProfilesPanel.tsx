import { useState } from 'react'
import { Metric, Panel } from './ui'

type ProfileName = 'throughput' | 'latency'
export type FeatureVisibleProfile = {
  profile: ProfileName
  label: string
  available: boolean
  source?: 'local' | 'archive'
  run_id?: string
  started_at?: string | null
  git_revision?: string | null
  driver_sha256?: string | null
  workload: { lanes: number; seconds: number; rate_per_lane: number; assets: number; redis_batch: number; offered_per_s: number }
  steady?: {
    feature_visible_per_s: number | null
    offered_per_s: number | null
    p95_ms: number | null
    p99_ms: number | null
    backlog_at_start: number | null
    backlog_at_end: number | null
    backlog_change: number | null
  }
  records?: number | null
  readback_records?: number | null
  reference_targets?: { throughput_over_100k: boolean | null; p95_under_100ms: boolean | null; backlog_not_growing: boolean | null }
  message?: string
}
export type FeatureVisibleProfilesReport = {
  report_type: 'feature_visible_profiles'
  report_version: string
  profiles: FeatureVisibleProfile[]
  scope: string
  note: string
  limitations: string[]
}

function rate(value?: number | null) {
  return value == null ? '—' : `${value.toLocaleString('zh-CN', { minimumFractionDigits: 1, maximumFractionDigits: 1 })} 条/s`
}
function milliseconds(value?: number | null) {
  return value == null ? '—' : `${value.toFixed(2)} ms`
}
function count(value?: number | null) {
  return value == null ? '—' : value.toLocaleString('zh-CN')
}
function outcome(value?: boolean | null) {
  return value == null ? '未给出' : value ? '达到' : '未达到'
}

export function FeatureVisibleProfilesPanel({ report, error }: { report: FeatureVisibleProfilesReport | null; error: string }) {
  const [selected, setSelected] = useState<ProfileName>('throughput')
  const active = report?.profiles.find(item => item.profile === selected) ?? report?.profiles[0]
  const target = active?.reference_targets
  return <Panel title="热特征性能档位" subtitle="隔离 FEATURE_VISIBLE 压测；这里只切换已保存报告的查看档位，不启动压测，也不改变默认业务链路" className="table-panel">
    {error && <p className="method-note" role="status">{error}</p>}
    {!report && !error && <p className="method-note" role="status">正在读取热特征档位报告…</p>}
    {report && active && <>
      <div className="profile-switch" role="group" aria-label="查看已保存的性能档位报告">
        {report.profiles.map(item => <button type="button" key={item.profile} aria-pressed={item.profile === active.profile} onClick={() => setSelected(item.profile)}>
          <span>{item.label}</span>
          <small>{item.available && item.run_id ? `${item.source === 'archive' ? '仓库归档' : '本机最近'} ${item.run_id.slice(0, 8)}` : '尚无完整报告'}</small>
          <strong>{item.profile === 'throughput' ? '主结论：10 万吞吐与 p95 同窗核对' : '辅助对照：较低输入负载下的时延'}</strong>
        </button>)}
      </div>
      {!active.available ? <p className="method-note" role="status">{active.message ?? '本机尚无该档位的完整压测报告。'}</p> : <>
        <div className="metrics three">
          <Metric label="稳态吞吐" value={rate(active.steady?.feature_visible_per_s)} detail={`计划输入 ${count(active.workload.offered_per_s)} 条/s · 排除前 10 秒`} />
          <Metric label="稳态 p95" value={milliseconds(active.steady?.p95_ms)} detail={active.profile === 'throughput' ? 'Kafka 输入至 Redis 可读；本轮稳态 p95 低于 100 ms' : 'Kafka 输入至 Redis 可读；低负载辅助对照'} />
          <Metric label="回读核对" value={count(active.readback_records)} detail={`输入 ${count(active.records)} 条 · 积压 ${count(active.steady?.backlog_at_start)} → ${count(active.steady?.backlog_at_end)}`} />
        </div>
        <p className="method-note">当前展示：{active.label}。{active.profile === 'throughput' ? `主结论取本档：本轮稳态完成 ${rate(active.steady?.feature_visible_per_s)}、p95 ${milliseconds(active.steady?.p95_ms)}，${target?.throughput_over_100k && target?.p95_under_100ms && target?.backlog_not_growing ? '三项目标均达到' : '具体以三项目标判定为准'}。` : '本档使用较低输入负载，只作为时延对照，不替代高吞吐档的主结论。'}</p>
        <ul className="profile-targets">
          <li>吞吐 &gt;10万条/s：<strong>{outcome(target?.throughput_over_100k)}</strong>（参考项）</li>
          <li>稳态 p95 &lt;100 ms：<strong>{outcome(target?.p95_under_100ms)}</strong>（参考项）</li>
          <li>积压不增长：<strong>{outcome(target?.backlog_not_growing)}</strong>（参考项）</li>
        </ul>
        <details className="evaluation-lineage">
          <summary>查看档位来源与测量范围</summary>
          <p className="method-note">证据来源：{active.source === 'archive' ? '随仓库交付的最终验收归档（不是本机重跑）' : '本机最近的完整压测报告'}。运行 ID {active.run_id ?? '—'} · {active.started_at ? new Date(active.started_at).toLocaleString('zh-CN') : '时间未记录'} · {active.workload.lanes} 路 × {count(active.workload.rate_per_lane)} 条/s · Redis 批次 {active.workload.redis_batch} · {active.workload.seconds} 秒 · {active.workload.assets} 个资产{active.git_revision ? ` · 压测源码提交 ${active.git_revision.slice(0, 12)}` : ''}{active.driver_sha256 ? ` · 驱动 SHA-256 ${active.driver_sha256.slice(0, 12)}…` : ''}。</p>
          <p className="method-note">复现入口：隔离压测驱动 <code>--profile {active.profile}</code>。这里的档位按钮只切换本页所见报告，不会启动新的基准任务。</p>
        </details>
      </>}
      <p className="method-note">{report.note}</p>
      <p className="method-note">{report.scope}</p>
      {report.limitations.length > 0 && <details className="evaluation-lineage"><summary>测量限制</summary><ul>{report.limitations.map(item => <li key={item}>{item}</li>)}</ul></details>}
    </>}
  </Panel>
}
