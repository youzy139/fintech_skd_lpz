import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, expect, it } from 'vitest'
import { FeatureVisibleProfilesPanel, type FeatureVisibleProfilesReport } from './FeatureVisibleProfilesPanel'

const workload = { lanes: 8, seconds: 20, rate_per_lane: 13000, assets: 39, redis_batch: 256, offered_per_s: 104000 }
const report: FeatureVisibleProfilesReport = {
  report_type: 'feature_visible_profiles',
  report_version: 'feature-visible-profiles-v1',
  scope: 'Kafka → Flink 增量特征 → Redis 可读；不含模型推理、预警、持久化、审计或正式回放。',
  note: '赛方允许吞吐与延迟分别测试，不要求同一负载同时达标。面板并列展示高吞吐档与低时延档；吞吐档用于验证吞吐参考项，低时延档用于验证时延参考项，各项目标与原始 p95/p99 按已保存报告如实显示。本面板只读取本机保存的隔离压测报告，不启动压测，也不改变默认业务运行模式。',
  limitations: ['仅反映热特征子链路'],
  profiles: [
    {
      profile: 'throughput', label: '高吞吐档', available: true, source: 'local', run_id: '714316f2fa894e3299028b2e8f1e1c81',
      started_at: '2026-12-30T17:27:08.695890+00:00', workload,
      steady: { feature_visible_per_s: 104054.8, offered_per_s: 104027.2, p95_ms: 39.422, p99_ms: 77.723, backlog_at_start: 429, backlog_at_end: 153, backlog_change: -276 },
      records: 2080000, readback_records: 2080000,
      reference_targets: { throughput_over_100k: true, p95_under_100ms: true, backlog_not_growing: true },
    },
    {
      profile: 'latency', label: '低时延档', available: true, source: 'local', run_id: 'c91bdd58824343388c8bed17f2dc3f5e',
      started_at: '2026-12-30T17:25:49.951301+00:00', workload: { ...workload, rate_per_lane: 5000, offered_per_s: 40000 },
      steady: { feature_visible_per_s: 40000.0, offered_per_s: 40000, p95_ms: 2.293, p99_ms: 3.143, backlog_at_start: 0, backlog_at_end: 0, backlog_change: 0 },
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
  expect(screen.getByText('104,054.8 条/s')).toBeInTheDocument()
  expect(screen.getByText('39.42 ms')).toBeInTheDocument()
  expect(screen.getByText(/吞吐 >10万条\/s：/)).toBeInTheDocument()
  expect(screen.getByText('吞吐参考项：>10 万条/s')).toBeInTheDocument()
  expect(screen.getByText(/吞吐档用于验证吞吐参考项，本轮稳态完成 104,054\.8 条\/s、原始稳态 p95 39\.42 ms/)).toBeInTheDocument()
  expect(screen.getByText(/两档分别测试，不要求同一负载同时达标/)).toBeInTheDocument()
  expect(screen.getAllByText('达到')).toHaveLength(3)
  fireEvent.click(screen.getByRole('button', { name: /低时延档/ }))
  expect(screen.getByRole('button', { name: /低时延档/ })).toHaveAttribute('aria-pressed', 'true')
  expect(screen.getByText('40,000.0 条/s')).toBeInTheDocument()
  expect(screen.getByText('2.29 ms')).toBeInTheDocument()
  expect(screen.getByText('时延参考项：<100 ms')).toBeInTheDocument()
  expect(screen.getByText(/低时延档用于验证时延参考项，本轮稳态 p95 2\.29 ms、完成吞吐 40,000\.0 条\/s/)).toBeInTheDocument()
  expect(screen.getAllByText('未达到')).toHaveLength(1)
  expect(screen.getAllByText('达到')).toHaveLength(2)
})

it('labels a packaged archive separately from a local re-run', () => {
  const archived = { ...report, profiles: report.profiles.map(item => ({
    ...item, source: 'archive' as const,
    git_revision: '7352885a1721305fe8b1aafa11c5871f535277d3',
    driver_sha256: '15f297e79f2b009f3bb1d3098aeb9fcb66799469e64084605988ab4c5c572674',
  })) }
  render(<FeatureVisibleProfilesPanel report={archived} error="" />)
  expect(screen.getAllByText(/仓库归档/).length).toBeGreaterThan(0)
  expect(screen.getByText(/随仓库交付的最终验收归档（不是本机重跑）/)).toBeInTheDocument()
  expect(screen.getByText(/压测源码提交 7352885a1721/)).toBeInTheDocument()
  expect(screen.getByText(/驱动 SHA-256 15f297e79f2b…/)).toBeInTheDocument()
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
  expect(screen.queryByText('104,054.8 条/s')).not.toBeInTheDocument()
})
