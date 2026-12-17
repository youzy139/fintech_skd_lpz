import { act, cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import ReplayCenter from './ReplayCenter'
import type { ReplayResult, ReplaySession } from './types'

const session: ReplaySession = {
  id: 'replay-1', run_id: 'run-1', mode: 'local', start_date: '2024-03-04', end_date: '2024-03-06', status: 'running', speed: 1, processed_days: 0, total_days: 3, current_date: null, progress: 0, error: null,
  event_stats: { produced_events: 3, consumed_events: 0, duplicate_events: 0, retry_count: 0, commit_count: 0 },
  timing: { engine_start_ms: 12.3, pipeline_start_ms: 4.2, last_day: { event_date: '2024-03-04', input_ms: 3.1, model_ms: 45.6, ack_ms: 0.8, total_ms: 49.5 }, processed_days: 1, total_day_ms: 49.5, average_day_ms: 49.5, max_day_ms: 49.5, pipeline: {} },
  latest_result: null,
}
const result: ReplayResult = {
  event_time: '2024-03-06', replay_time: '2024-03-06T10:00:00Z', input_start: '2024-01-01', input_end: '2024-03-06', input_records: 2, observed_assets: ['A', 'B'],
  features: { market_return: 0.01, volatility: 0.2, momentum: 0.05, correlation: 0.3, trend: 0.02, sample_count: 2 },
  state: { date: '2024-03-06', label: '趋势上涨 · C0', confidence: 0.82, model_version: 'walk-forward-20240305', trained_through: '2024-03-05', features: { volatility: 0.2, momentum: 0.05, correlation: 0.3, sample_count: 2 }, contributions: [] },
  alerts: [], model_version: 'walk-forward-20240305',
}
let backfillResults: { sequence: number; event_date: string; result: ReplayResult }[] = []

class MockWebSocket {
  static instances: MockWebSocket[] = []
  onopen: (() => void) | null = null
  onmessage: ((event: { data: string }) => void) | null = null
  onclose: ((event: { code: number; reason: string }) => void) | null = null
  onerror: (() => void) | null = null
  constructor(public url: string) { MockWebSocket.instances.push(this) }
  close() { this.onclose?.({ code: 1000, reason: '' }) }
  emit(message: unknown) { this.onmessage?.({ data: JSON.stringify(message) }) }
}

describe('ReplayCenter', () => {
  beforeEach(() => {
    window.history.replaceState(null, '', '/')
    MockWebSocket.instances = []
    backfillResults = []
    vi.stubGlobal('WebSocket', MockWebSocket)
    vi.stubGlobal('fetch', vi.fn((path: string, init?: RequestInit) => {
      let body: unknown = null
      if (path === '/api/replay/calendar') body = { min_date: '2024-01-01', max_date: '2024-03-06', suggested_start: '2024-03-04', suggested_end: '2024-03-06' }
      if (path === '/api/kafka/status') body = { enabled: true, bootstrap_servers: '127.0.0.1:9092', topic: 'test.replay.days', topic_partitions: 1, connection: 'on-demand' }
      if (path === '/api/flink/status') body = { enabled: true, rest_url: 'http://127.0.0.1:8081', output_topic: 'test.features.days', late_topic: 'test.late.days', checkpoint_interval_ms: 2000, connection: 'on-demand' }
      if (path === '/api/replay/sessions' && init?.method === 'POST') body = { ...session, status: 'pending', mode: JSON.parse(String(init.body)).mode }
      if (path.includes('/results?')) body = { session_id: 'replay-1', results: backfillResults, next_sequence: backfillResults.at(-1)?.sequence ?? 0, has_more: false }
      if (path.endsWith('/start') || path.endsWith('/resume')) body = session
      if (path.endsWith('/pause')) body = { ...session, status: 'paused', processed_days: 1, current_date: '2024-03-04', progress: 1 / 3 }
      if (path.endsWith('/speed')) body = { ...session, speed: 2 }
      return Promise.resolve({ ok: true, json: () => Promise.resolve(body) })
    }))
  })
  afterEach(() => { cleanup(); vi.unstubAllGlobals(); vi.restoreAllMocks() })

  it('waits for the current session before allowing replay input', async () => {
    const originalFetch = vi.mocked(fetch).getMockImplementation()!
    let resolveCurrent!: (response: Response) => void
    vi.mocked(fetch).mockImplementation((...args) => String(args[0]) === '/api/replay/sessions/current'
      ? new Promise<Response>(resolve => { resolveCurrent = resolve })
      : originalFetch(...args))
    render(<ReplayCenter />)
    expect(screen.getByLabelText('回放开始日期')).toBeDisabled()
    expect(screen.getByLabelText('回放速度')).toBeDisabled()
    expect(screen.getByRole('button', { name: '开始回放' })).toBeDisabled()
    await act(async () => resolveCurrent({ ok: true, json: async () => null } as Response))
    await waitFor(() => expect(screen.getByLabelText('回放开始日期')).toBeEnabled())
    fireEvent.change(screen.getByLabelText('回放开始日期'), { target: { value: '2024-03-05' } })
    fireEvent.click(screen.getByRole('button', { name: '开始回放' }))
    await waitFor(() => {
      const creation = vi.mocked(fetch).mock.calls.find(([path]) => path === '/api/replay/sessions')
      expect(JSON.parse(String(creation?.[1]?.body))).toMatchObject({ start_date: '2024-03-05', end_date: '2024-03-06' })
    })
  })

  it('retries failed initialization before enabling replay controls', async () => {
    const originalFetch = vi.mocked(fetch).getMockImplementation()!
    let failed = true
    vi.mocked(fetch).mockImplementation((...args) => String(args[0]) === '/api/replay/calendar' && failed
      ? Promise.reject(new Error('日历服务暂不可用'))
      : originalFetch(...args))
    render(<ReplayCenter />)
    expect(await screen.findByRole('alert')).toHaveTextContent('日历服务暂不可用')
    expect(screen.getByLabelText('回放开始日期')).toBeDisabled()
    failed = false
    fireEvent.click(screen.getByRole('button', { name: '重新加载回放配置' }))
    await waitFor(() => expect(screen.getByLabelText('回放开始日期')).toBeEnabled())
    expect(screen.getByLabelText('回放开始日期')).toHaveValue('2024-03-04')
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
  })

  it('retains a rejected pending session and retries without creating another', async () => {
    const originalFetch = vi.mocked(fetch).getMockImplementation()!
    let rejected = true
    vi.mocked(fetch).mockImplementation((...args) => {
      if (String(args[0]).endsWith('/start') && rejected) return Promise.resolve({ ok: false, status: 429, json: async () => ({ detail: '回放计算已达并发上限，请暂停其他回放后重试' }) } as Response)
      return originalFetch(...args)
    })
    render(<ReplayCenter />)
    const start = await screen.findByRole('button', { name: '开始回放' })
    await waitFor(() => expect(start).toBeEnabled())
    fireEvent.click(start)
    expect(await screen.findByRole('alert')).toHaveTextContent('并发上限')
    expect(screen.getByText('待开始')).toBeInTheDocument()
    rejected = false
    fireEvent.click(screen.getByRole('button', { name: '启动此会话' }))
    expect(await screen.findByRole('button', { name: '暂停' })).toBeInTheDocument()
    expect(vi.mocked(fetch).mock.calls.filter(([path]) => path === '/api/replay/sessions')).toHaveLength(1)
  })

  it.each([
    [4429, 'connection_limit', '订阅连接已达并发上限，请关闭其他回放页面后刷新重试'],
    [1013, 'connection_lease_unavailable', '订阅服务暂时不可用，请稍后刷新重试；回放结果仍可在恢复后补拉'],
  ])('explains subscription rejection %s and stops reconnecting', async (code, reason, message) => {
    render(<ReplayCenter />)
    const start = await screen.findByRole('button', { name: '开始回放' })
    await waitFor(() => expect(start).toBeEnabled())
    fireEvent.click(start)
    await waitFor(() => expect(MockWebSocket.instances).toHaveLength(1))
    const timer = vi.spyOn(globalThis, 'setTimeout')
    act(() => MockWebSocket.instances[0].onclose?.({ code, reason }))
    expect(screen.getByRole('alert')).toHaveTextContent(message)
    expect(timer).not.toHaveBeenCalled()
  })

  it('controls a replay and renders daily calculated results from websocket messages', async () => {
    render(<ReplayCenter />)
    const start = await screen.findByRole('button', { name: '开始回放' })
    await waitFor(() => expect(start).toBeEnabled())
    fireEvent.click(start)
    await waitFor(() => expect(MockWebSocket.instances).toHaveLength(1))
    const socket = MockWebSocket.instances[0]
    expect(socket.url).toContain('/ws/replay/replay-1')
    act(() => socket.onerror?.())
    expect(screen.getByRole('alert')).toHaveTextContent('回放推送连接中断')
    act(() => { socket.onopen?.(); socket.emit({ type: 'replay_snapshot', session }) })
    expect(screen.getByText('结果推送已连接')).toBeInTheDocument()
    expect(screen.queryByText(/回放推送连接中断/)).toBeNull()

    fireEvent.change(screen.getByRole('combobox', { name: '回放速度' }), { target: { value: '2' } })
    await waitFor(() => expect(fetch).toHaveBeenCalledWith('/api/replay/sessions/replay-1/speed', expect.objectContaining({ method: 'POST' })))
    fireEvent.click(screen.getByRole('button', { name: '暂停' }))
    expect(await screen.findByRole('button', { name: '继续' })).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: '继续' }))
    await waitFor(() => expect(fetch).toHaveBeenCalledWith('/api/replay/sessions/replay-1/resume', expect.objectContaining({ method: 'POST' })))

    const completed = { ...session, status: 'completed', processed_days: 3, current_date: '2024-03-06', progress: 1, latest_sequence: 3, latest_result: result }
    act(() => socket.emit({ type: 'replay_day', sequence: 3, session: completed, result }))
    expect(screen.getByText('趋势上涨 · C0')).toBeInTheDocument()
    expect(screen.getByText('2 条 · 2 个资产')).toBeInTheDocument()
    expect(screen.getByText('2024-01-01 至 2024-03-06')).toBeInTheDocument()
    expect(screen.getByText('walk-forward-20240305')).toBeInTheDocument()
    expect(screen.getByText('3 / 3 个交易日')).toBeInTheDocument()
    expect(screen.getByText('当前事件日没有新增预警')).toBeInTheDocument()
    expect(screen.getByText('运行追踪与阶段耗时')).toBeInTheDocument()
    expect(screen.getByText('run-1')).toBeInTheDocument()
    expect(screen.getByText('模型计算')).toBeInTheDocument()
    expect(screen.getByText('45.6 ms')).toBeInTheDocument()
  })

  it('prefills a research-case replay link without starting it automatically', async () => {
    window.history.replaceState(null, '', '/#/replay?start=2024-02-01&end=2024-02-02&mode=local')
    render(<ReplayCenter />)
    const start = await screen.findByLabelText('回放开始日期')
    await waitFor(() => expect(start).toBeEnabled())
    expect(start).toHaveValue('2024-02-01')
    expect(screen.getByLabelText('回放结束日期')).toHaveValue('2024-02-02')
    expect(MockWebSocket.instances).toHaveLength(0)
    fireEvent.click(screen.getByRole('button', { name: '开始回放' }))
    await waitFor(() => {
      const creation = vi.mocked(fetch).mock.calls.find(([path]) => path === '/api/replay/sessions')
      expect(JSON.parse(String(creation?.[1]?.body))).toMatchObject({ start_date: '2024-02-01', end_date: '2024-02-02', mode: 'local' })
    })
  })

  it('creates an event-queue replay when that delivery method is selected', async () => {
    render(<ReplayCenter />)
    const channel = await screen.findByRole('combobox', { name: '投递方式' })
    await waitFor(() => expect(channel).toBeEnabled())
    expect(screen.getByRole('option', { name: 'Kafka 事件队列' })).toBeEnabled()
    expect(screen.getByRole('option', { name: 'Flink 事件时间窗口' })).toBeEnabled()
    expect(screen.getByRole('option', { name: '本地直连' })).toBeEnabled()
    fireEvent.change(channel, { target: { value: 'kafka' } })
    expect(screen.getByText('事件队列（Kafka） · 非实时行情')).toBeInTheDocument()
    expect(screen.getByText(/Kafka 按事件日期排队传输，至少一次投递并确认位点。/)).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: '开始回放' }))
    await waitFor(() => {
      const creation = vi.mocked(fetch).mock.calls.find(([path]) => path === '/api/replay/sessions')
      expect(creation).toBeDefined()
      expect(JSON.parse(String(creation?.[1]?.body))).toMatchObject({ mode: 'kafka', start_date: '2024-03-04', end_date: '2024-03-06' })
    })
  })

  it('creates an event-time-window replay when that delivery method is selected', async () => {
    const originalFetch = vi.mocked(fetch).getMockImplementation()!
    let resolveCreation!: (response: Response) => void
    vi.mocked(fetch).mockImplementation((...args) => String(args[0]) === '/api/replay/sessions'
      ? new Promise<Response>(resolve => { resolveCreation = resolve })
      : originalFetch(...args))
    render(<ReplayCenter />)
    const channel = await screen.findByRole('combobox', { name: '投递方式' })
    await waitFor(() => expect(channel).toBeEnabled())
    fireEvent.change(channel, { target: { value: 'flink' } })
    expect(screen.getByText('事件时间窗口（Flink） · 非实时行情')).toBeInTheDocument()
    expect(screen.getByText(/Kafka \+ Flink 按天开窗、精确一次输出，可用 Savepoint 恢复。/)).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: '开始回放' }))
    await waitFor(() => {
      const creation = vi.mocked(fetch).mock.calls.find(([path]) => path === '/api/replay/sessions')
      expect(creation).toBeDefined()
      expect(JSON.parse(String(creation?.[1]?.body))).toMatchObject({ mode: 'flink', start_date: '2024-03-04', end_date: '2024-03-06' })
    })
    expect(MockWebSocket.instances).toHaveLength(0)
    await act(async () => resolveCreation({ ok: true, json: async () => ({ ...session, mode: 'flink', status: 'pending' }) } as Response))
    await waitFor(() => expect(MockWebSocket.instances).toHaveLength(1))
    act(() => MockWebSocket.instances[0].emit({
      type: 'replay_status',
      session: { ...session, mode: 'flink', flink_job_id: 'job-1', savepoint_path: 'file:///savepoints/savepoint-1', event_stats: { ...session.event_stats, stale_jobs_stopped: 1 }, feature_shadow: { matched: 3, mismatched: 1, skipped: 2 }, timing: { ...session.timing, pipeline: { stale_job_stop_ms: 800, job_start_ms: 5000, job_stop_ms: 1200 } } },
    }))
    expect(screen.getByText('Flink 作业 ID')).toBeInTheDocument()
    expect(screen.getByText('job-1')).toBeInTheDocument()
    expect(screen.getByLabelText('Flink 六列特征核对')).toHaveTextContent('六列一致 3 日有差异 1 日未核对 2 日')
    expect(screen.getByText('file:///savepoints/savepoint-1')).toBeInTheDocument()
    expect(screen.getByTitle('只清理由本系统识别、且属于当前会话和运行的旧作业')).toHaveTextContent('遗留作业清理 1')
    expect(screen.getByText('作业与首检查点就绪')).toBeInTheDocument()
    expect(screen.getByText('Savepoint 停止')).toBeInTheDocument()
    expect(screen.getByText('状态与预警仍使用 Python 结果')).toBeInTheDocument()
    act(() => MockWebSocket.instances[0].emit({
      type: 'replay_status',
      session: { ...session, mode: 'flink', feature_shadow: { matched: 3, mismatched: 1, skipped: 0, fed: 3, python_fallback: 1, last_source: 'python' } },
    }))
    const stats = screen.getByLabelText('Flink 六列特征核对')
    expect(stats).toHaveTextContent('Flink 供给 3 日')
    expect(stats).toHaveTextContent('Python 回退 1 日')
    expect(stats).toHaveTextContent('最近一日状态与预警来源 · Python')
  })

  it('keeps failures, fallback and delivery warnings visible while evidence stays collapsed', async () => {
    render(<ReplayCenter />)
    const start = screen.getByRole('button', { name: '开始回放' })
    await waitFor(() => expect(start).toBeEnabled())
    fireEvent.click(start)
    await waitFor(() => expect(MockWebSocket.instances).toHaveLength(1))
    const failed = {
      ...session, mode: 'flink', status: 'failed', latest_result: result, error: '回放作业停止失败',
      recovery: { state: 'failed', count: 1, rebuild_ms: null },
      event_stats: { ...session.event_stats, retry_count: 2 },
      feature_shadow: { matched: 1, mismatched: 1, skipped: 0, fed: 1, python_fallback: 1, last_source: 'python' },
    }
    const socket = MockWebSocket.instances[0]
    act(() => socket.emit({ type: 'replay_status', session: failed }))
    const review = screen.getByRole('region', { name: '回放复核' })
    expect(review.querySelectorAll('details')).toHaveLength(5)
    expect(review.querySelector('details[open]')).toBeNull()
    expect(screen.getByRole('alert')).toHaveTextContent('回放作业停止失败')
    const progress = screen.getByRole('region', { name: '回放进度' })
    for (const text of ['恢复失败', '消费已重试 2 次', 'Flink 特征有差异 1 日', 'Python 回退 1 日']) {
      expect(progress).toHaveTextContent(text)
    }
    fireEvent.click(screen.getByText('当日输入与模型证据'))
    expect(screen.getByText(result.model_version)).toBeVisible()
    act(() => socket.emit({ type: 'replay_status', session: failed }))
    expect(review.querySelectorAll('details[open]')).toHaveLength(1)
    fireEvent.click(screen.getByText('当日输入与模型证据'))
    expect(screen.getByText(result.model_version)).not.toBeVisible()
    expect(screen.getByText('趋势上涨 · C0')).toBeVisible()
  })

  it('backfills missed results and ignores stale sequences', async () => {
    backfillResults = [{ sequence: 3, event_date: result.event_time, result }]
    render(<ReplayCenter />)
    const start = await screen.findByRole('button', { name: '开始回放' })
    await waitFor(() => expect(start).toBeEnabled())
    fireEvent.click(start)
    await waitFor(() => expect(MockWebSocket.instances).toHaveLength(1))
    const socket = MockWebSocket.instances[0]
    act(() => socket.onopen?.())
    expect(await screen.findByText('趋势上涨 · C0')).toBeInTheDocument()
    expect(fetch).toHaveBeenCalledWith('/api/replay/sessions/replay-1/results?after=0&limit=100', expect.anything())
    expect(screen.getByText('结果序列').nextElementSibling?.textContent).toBe('3')

    const stale = { ...result, state: { ...result.state, label: '旧结果' } }
    act(() => socket.emit({ type: 'replay_day', sequence: 2, session: { ...session, latest_sequence: 2, latest_result: stale }, result: stale }))
    expect(screen.queryByText('旧结果')).not.toBeInTheDocument()
    expect(screen.getByText('趋势上涨 · C0')).toBeInTheDocument()

    act(() => socket.emit({ type: 'replay_reset', session: { ...session, status: 'pending', processed_days: 0, latest_sequence: 0, latest_result: null } }))
    act(() => socket.emit({ type: 'replay_day', sequence: 1, session: { ...session, latest_sequence: 1, latest_result: result }, result }))
    expect(screen.getByText('结果序列').nextElementSibling?.textContent).toBe('1')
    expect(screen.getByText('趋势上涨 · C0')).toBeInTheDocument()
  })

  it('renders missing warm-up features from backfill without treating them as zero', async () => {
    const missing: ReplayResult = {
      ...result,
      state: null,
      model_version: 'walk-forward-warm-up',
      features: { ...result.features, momentum: null, correlation: null },
    }
    backfillResults = [{ sequence: 1, event_date: missing.event_time, result: missing }]
    render(<ReplayCenter />)
    const start = await screen.findByRole('button', { name: '开始回放' })
    await waitFor(() => expect(start).toBeEnabled())
    fireEvent.click(start)
    await waitFor(() => expect(MockWebSocket.instances).toHaveLength(1))
    act(() => MockWebSocket.instances[0].onopen?.())

    expect(await screen.findByText('历史特征准备中')).toBeInTheDocument()
    expect(screen.getByText('有效历史不足时不强行识别')).toBeInTheDocument()
    fireEvent.click(screen.getByText('当日输入与模型证据'))
    expect(screen.getByText(/“—”表示历史窗口不足或无法计算，不代表 0/)).toBeInTheDocument()
    const features = screen.getByRole('heading', { name: '当日特征' }).closest('section')!
    expect(within(features).getAllByText('—')).toHaveLength(2)
    expect(within(features).queryByText('0.00%')).not.toBeInTheDocument()
    expect(within(features).queryByText('0.000')).not.toBeInTheDocument()
  })
})
