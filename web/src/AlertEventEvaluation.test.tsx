import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import AlertEventEvaluation from './AlertEventEvaluation'
import type { AlertEvaluationRuleSummary, AlertEvaluationSummary, AlertEventEvaluationReport } from './types'

function ruleResult(eventCount: number, matchedEventCount: number | null): AlertEvaluationRuleSummary {
  const matched = matchedEventCount ?? 0
  return {
    raw_daily_alert_count: 2, episode_count: 1, event_count: eventCount,
    matched_episode_count: matched, matched_event_count: matched,
    episode_precision: matched, event_recall: matchedEventCount,
    unassociated_episode_count: 1 - matched, unassociated_episodes_per_100_state_days: (1 - matched) * 100 / 130,
    lead_lag_state_days: { count: matched, early: 0, on_event_state_day: matched, late: 0, min: matched ? 0 : null, median: matched ? 0 : null, max: matched ? 0 : null },
    confidence_intervals: {
      episode_precision: { lower: matched ? .5 : null, upper: matched ? 1 : null, confidence: .95, method: 'wilson-score' },
      event_recall: { lower: matchedEventCount === null ? null : .5, upper: matchedEventCount === null ? null : 1, confidence: .95, method: 'wilson-score' },
    },
  }
}

function summary(window_state_days: number): AlertEvaluationSummary {
  return {
    window_state_days,
    state_days: { count: 130, first: '2024-01-01', last: '2024-05-09' },
    input_digests: { algorithm: 'sha256', state_days: 'states', alerts: 'alerts', events: 'events' },
    rules: {
      HIGH_VOLATILITY: ruleResult(1, 1),
      HIGH_CORRELATION: ruleResult(0, null),
      REGIME_CHANGE: ruleResult(0, null),
    },
  }
}

const report: AlertEventEvaluationReport = {
  schema_version: 1, report_type: 'alert_event_evaluation', evaluation_version: 'alert-event-evaluation-v1', evaluation_id: 'alert-events-test',
  protocol_version: 'evaluation-v1-draft', protocol_status: 'draft_pending_team_review',
  event_set: {
    annotation_version: 'annotation-test', submitted_count: 2, approved_count: 1, excluded_count: 1,
    partition_counts: { development: 1 }, approved_events: [],
    excluded_events: [{ event_id: 'draft-1', review_status: 'draft', reason: 'review_status_not_approved' }],
    review_boundary: '系统不验证真实标注过程。',
  },
  state_days: { count: 130, first: '2024-01-01', last: '2024-05-09' },
  rule_versions: ['rules-test'], model_versions: ['model-test'], trained_through: '2024-05-08',
  lineage: { input_version: 'input-test', feature_version: 'features-test', data_version: 'data-test', source_sha256: { 'alert_evaluation.py': 'digest' } },
  primary: { ...summary(5), schema_version: 1, matching_version: 'alert-episode-v1', metric_definitions: {}, limitations: [] },
  summary: summary(5), sensitivity: { '1': summary(1), '10': summary(10) },
  baseline: { name: 'single_metric_and_fixed_interval', window_state_days: 5, fixed_interval_state_days: 63, description: '固定间隔对照', summary: summary(5) },
  metric_definitions: {}, limitations: ['未关联 episode 不自动称为误报。'],
}

const approvedEvent = {
  event_id: 'event-1', category: 'synthetic-test', event_date: '2024-01-06', applicable_rules: ['HIGH_VOLATILITY'],
  published_at: '2024-01-06T09:00:00+08:00', timezone: 'Asia/Shanghai', window_start: '2024-01-01', window_end: '2024-01-31',
  source_url: 'https://example.com/event', source_title: '合成契约测试事件', retrieved_at: '2024-02-01T09:00:00+08:00',
  annotator: 'annotator-a', reviewer: 'reviewer-b', review_status: 'approved', asset_scope: ['TEST'],
  relevance: '程序契约测试', uncertainty: '不代表真实金融效果', partition: 'development',
}

describe('AlertEventEvaluation', () => {
  afterEach(() => { cleanup(); vi.unstubAllGlobals(); vi.restoreAllMocks() })

  it('does not fetch on mount and renders primary, sensitivity, baseline and export after submission', async () => {
    const fetchMock = vi.fn((_input: RequestInfo | URL, _init?: RequestInit) => Promise.resolve({ ok: true, json: async () => report } as Response))
    vi.stubGlobal('fetch', fetchMock)
    render(<AlertEventEvaluation />)
    expect(screen.getByRole('heading', { name: '已复核事件集评估' })).toBeInTheDocument()
    expect(fetchMock).not.toHaveBeenCalled()
    expect((screen.getByRole('textbox', { name: '事件集 JSON' }) as HTMLTextAreaElement).value).toContain('"review_status": "draft"')

    fireEvent.change(screen.getByRole('textbox', { name: '标注版本' }), { target: { value: 'annotation-test' } })
    fireEvent.change(screen.getByRole('textbox', { name: '事件集 JSON' }), { target: { value: JSON.stringify([approvedEvent]) } })
    fireEvent.click(screen.getByRole('button', { name: '运行事件评估' }))

    expect(await screen.findByRole('heading', { name: '主评估：按规则' })).toBeInTheDocument()
    expect(fetchMock).toHaveBeenCalledTimes(1)
    const [path, init] = fetchMock.mock.calls[0]
    expect(path).toBe('/api/regimes/evaluation/alerts')
    expect(JSON.parse(String(init?.body))).toEqual({ annotation_version: 'annotation-test', events: [approvedEvent] })
    expect(screen.getByRole('heading', { name: '窗口敏感性' })).toBeInTheDocument()
    expect(screen.getByRole('heading', { name: '当前规则与基线对照' })).toBeInTheDocument()
    expect(screen.getAllByText('50.00% ～ 100.00%').length).toBeGreaterThan(0)
    expect(screen.getByText(/未进入指标：draft-1/)).toBeInTheDocument()
    expect(screen.getByRole('button', { name: '导出评估 JSON' })).toBeInTheDocument()
  })

  it('shows server validation when no submitted event is approved', async () => {
    vi.stubGlobal('fetch', vi.fn(() => Promise.resolve({
      ok: false, status: 422,
      json: async () => ({ detail: '没有复核通过的事件，不能生成金融事件评估指标' }),
    } as Response)))
    render(<AlertEventEvaluation />)
    fireEvent.change(screen.getByRole('textbox', { name: '标注版本' }), { target: { value: 'annotation-test' } })
    fireEvent.click(screen.getByRole('button', { name: '运行事件评估' }))
    expect(await screen.findByRole('alert')).toHaveTextContent('没有复核通过的事件，不能生成金融事件评估指标')
    expect(screen.queryByRole('heading', { name: '主评估：按规则' })).not.toBeInTheDocument()
  })

  it('rejects malformed JSON locally without calling the API', () => {
    const fetchMock = vi.fn()
    vi.stubGlobal('fetch', fetchMock)
    render(<AlertEventEvaluation />)
    fireEvent.change(screen.getByRole('textbox', { name: '标注版本' }), { target: { value: 'annotation-test' } })
    fireEvent.change(screen.getByRole('textbox', { name: '事件集 JSON' }), { target: { value: '{broken' } })
    fireEvent.click(screen.getByRole('button', { name: '运行事件评估' }))
    expect(screen.getByRole('alert')).toHaveTextContent('事件集不是有效 JSON')
    expect(fetchMock).not.toHaveBeenCalled()
  })
})
