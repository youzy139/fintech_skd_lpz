import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, expect, it } from 'vitest'
import { FeatureVisibleProfilesPanel, type FeatureVisibleProfilesReport } from './FeatureVisibleProfilesPanel'

const workload = { lanes: 8, seconds: 20, rate_per_lane: 13000, assets: 39, redis_batch: 256, offered_per_s: 104000 }
const report: FeatureVisibleProfilesReport = {
  report_type: 'feature_visible_profiles',
  report_version: 'feature-visible-profiles-v1',
  scope: 'Kafka → Flink 增量特征 → Redis 可读；不含模型推理、预警、持久化、审计或正式回放。',
  note: '赛方允许吞吐与延迟分别测试，不要求同一负载同时达标。本面板只读取本机保存的隔离压测报告，不启动压测，也不改变默认业务运行模式。',
  limitations: ['仅反映热特征子链路'],
  profiles: [
    {
      profile: 'throughput', label: '高吞吐档', available: true, source: 'local', run_id: '9ceb0ab34a1c407faa48775293d96b5a',
      started_at: '2026-12-21T09:01:33.818350+00:00', workload,
      steady: { feature_visible_per_s: 104003.8, offered_per_s: 104000, p95_ms: 590.903, p99_ms: 641.949, backlog_at_start: 493, backlog_at_end: 487, backlog_change: -6 },
      records: 2080000, readback_records: 2080000,
      reference_targets: { throughput_over_100k: true, p95_under_100ms: false, backlog_not_growing: true },
    },
    {
      profile: 'latency', label: '低时延档', available: true, source: 'local', run_id: 'c903ffff1bc1460d8b06292783c6e6fd',
      started_at: '2026-12-21T09:02:33.818350+00:00', workload: { ...workload, rate_per_lane: 5000, offered_per_s: 40000 },
      steady: { feature_visible_per_s: 40003.0, offered_per_s: 40000, p95_ms: 6.923, p99_ms: 16.85, backlog_at_start: 102, backlog_at_end: 72, backlog_change: -30 },
      records: 800000, readback_records: 800000,
      reference_targets: { throughput_over_100k: false, p95_under_100ms: true, backlog_not_growing: true },
    },
  ],
}

afterEach(cleanup)

it('switches between saved throughput and latency reports without claiming to launch a benchmark', () => {
  render(<FeatureVisibleProfilesPanel report={report} error="" />)
  expect(screen.getByRole('heading', { name: '热特征性能档位' })).toBeInTheDocument()
  expect(screen.getByText(/只切换已保存报告的查看档位/)).toBeInTheDocument()
  const throughput = screen.getByRole('button', { name: /高吞吐档/ })
  expect(throughput).toHaveAttribute('aria-pressed', 'true')
  expect(screen.getByText('104,003.8 条/s')).toBeInTheDocument()
  expect(screen.getByText('590.90 ms')).toBeInTheDocument()
  expect(screen.getByText(/吞吐 >10万条\/s：/)).toBeInTheDocument()
  expect(screen.getByText('未达到')).toBeInTheDocument()
  fireEvent.click(screen.getByRole('button', { name: /低时延档/ }))
  expect(screen.getByRole('button', { name: /低时延档/ })).toHaveAttribute('aria-pressed', 'true')
  expect(screen.getByText('40,003.0 条/s')).toBeInTheDocument()
  expect(screen.getByText('6.92 ms')).toBeInTheDocument()
  expect(screen.getAllByText('达到')).toHaveLength(2)
})

it('labels a packaged archive separately from a local re-run', () => {
  const archived = { ...report, profiles: report.profiles.map(item => ({ ...item, source: 'archive' as const })) }
  render(<FeatureVisibleProfilesPanel report={archived} error="" />)
  expect(screen.getAllByText(/仓库归档/).length).toBeGreaterThan(0)
  expect(screen.getByText(/随仓库交付的最终验收归档（不是本机重跑）/)).toBeInTheDocument()
})

it('shows an explicit missing-report state for a profile without a complete report', () => {
  const missing = {
    ...report,
    profiles: report.profiles.map(item => item.profile === 'throughput'
      ? { profile: 'throughput' as const, label: '高吞吐档', available: false, workload: item.workload, message: '本机尚无该档位的完整压测报告' }
      : item),
  }
  render(<FeatureVisibleProfilesPanel report={missing} error="" />)
  expect(screen.getByText('本机尚无该档位的完整压测报告')).toBeInTheDocument()
  expect(screen.queryByText('104,003.8 条/s')).not.toBeInTheDocument()
})
