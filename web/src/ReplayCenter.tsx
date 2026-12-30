import { useEffect, useRef, useState } from 'react'
import { api } from './api'
import { useAuth } from './Auth'
import { directionTone, percent } from './format'
import { confidenceLabel, featureNames } from './labels'
import Icon from './Icon'
import './replay-center.css'
import { AlertList, ErrorMessage, Metric, Panel } from './ui'
import type { FlinkStatus, KafkaStatus, ReplayCalendar, ReplayResultsPage, ReplaySession } from './types'

const statusNames = { pending: '待开始', running: '运行中', paused: '已暂停', completed: '已完成', failed: '失败' }
const reconnectNotice = '回放推送连接中断，将自动重连并补拉结果'
const recoveryNames = { none: '无需恢复', paused: '可恢复暂停', rebuilding: '正在重建模型', completed: '恢复完成', failed: '恢复失败' }
const speeds = [0.5, 1, 2, 5, 10]
const pipelineNames: Record<string, string> = { consumer_start_ms: '消费连接启动', producer_start_ms: '生产连接启动', production_ms: '事件生产', control_ms: '控制事件发送', consumer_wait_ms: '消费与窗口等待', commit_ms: '位点提交累计', stale_job_stop_ms: '遗留作业清理', job_start_ms: '作业与首检查点就绪', job_stop_ms: 'Savepoint 停止' }
const channelNames: Record<'local' | 'kafka' | 'flink', string> = { local: '本地直连', kafka: 'Kafka 事件队列', flink: 'Flink 事件时间窗口' }
const channelHints: Record<'local' | 'kafka' | 'flink', string> = {
  local: '不经过中间件，按事件日期直接读取行情。',
  kafka: 'Kafka 按事件日期排队传输，至少一次投递并确认位点。',
  flink: 'Kafka + Flink 按天开窗、精确一次输出，可用 Savepoint 恢复。',
}
type ReplayMessage = { type: string; sequence?: number; session: ReplaySession }
function post<T>(path: string, body?: unknown) { return api<T>(path, undefined, { method: 'POST', headers: body === undefined ? undefined : { 'Content-Type': 'application/json' }, body: body === undefined ? undefined : JSON.stringify(body) }) }
function featureValue(key: string, value: number | null) { return value === null ? '—' : key === 'correlation' ? value.toFixed(3) : key === 'sample_count' ? value.toFixed(0) : percent(value) }
function milliseconds(value: number | null | undefined) { return value === null || value === undefined ? '—' : `${value.toFixed(value >= 100 ? 0 : 1)} ms` }
type ReplayRequest = { start: string; end: string; mode: 'local' | 'kafka' | 'flink' }
function replayRequestFromHash(range: ReplayCalendar): ReplayRequest | null {
  const query = window.location.hash.split('?')[1]
  if (!query) return null
  const params = new URLSearchParams(query)
  const start = params.get('start') ?? ''
  const end = params.get('end') ?? ''
  const iso = /^\d{4}-\d{2}-\d{2}$/
  if (!iso.test(start) || !iso.test(end) || start > end || start < range.min_date || end > range.max_date) return null
  const requested = params.get('mode')
  const mode = requested === 'kafka' || requested === 'flink' ? requested : 'local'
  return { start, end, mode }
}

export default function ReplayCenter() {
  const { user } = useAuth()
  const [calendar, setCalendar] = useState<ReplayCalendar | null>(null)
  const [kafkaStatus, setKafkaStatus] = useState<KafkaStatus | null>(null)
  const [flinkStatus, setFlinkStatus] = useState<FlinkStatus | null>(null)
  const [session, setSession] = useState<ReplaySession | null>(null)
  const [startDate, setStartDate] = useState('')
  const [endDate, setEndDate] = useState('')
  const [speed, setSpeed] = useState(1)
  const [mode, setMode] = useState<'local' | 'kafka' | 'flink'>('local')
  const [busy, setBusy] = useState(false)
  const [connected, setConnected] = useState(false)
  const [error, setError] = useState('')
  const [initializing, setInitializing] = useState(true)
  const [initializeAttempt, setInitializeAttempt] = useState(0)
  const lastSequence = useRef(0)
  const replayGeneration = useRef(0)
  useEffect(() => {
    const controller = new AbortController()
    setInitializing(true); setError('')
    Promise.all([api<ReplayCalendar>('/api/replay/calendar', controller.signal), api<ReplaySession | null>('/api/replay/sessions/current', controller.signal), api<KafkaStatus>('/api/kafka/status', controller.signal), api<FlinkStatus>('/api/flink/status', controller.signal)])
      .then(([range, current, kafka, flink]) => {
        if (controller.signal.aborted) return
        setCalendar(range); setKafkaStatus(kafka); setFlinkStatus(flink)
        const requested = replayRequestFromHash(range)
        const start = requested?.start ?? current?.start_date ?? range.suggested_start
        const end = requested?.end ?? current?.end_date ?? range.suggested_end
        const mode = requested?.mode ?? current?.mode ?? 'local'
        setStartDate(start); setEndDate(end)
        setSession(current && requested && (current.start_date !== start || current.end_date !== end || current.mode !== mode) ? null : current)
        setSpeed(current?.speed ?? 1); setMode(mode)
      })
      .catch(reason => { if (!controller.signal.aborted) setError(reason instanceof Error ? reason.message : '无法加载回放日历') })
      .finally(() => { if (!controller.signal.aborted) setInitializing(false) })
    return () => controller.abort()
  }, [initializeAttempt])
  useEffect(() => {
    if (!session) return
    const sessionId = session.id
    const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:'
    let disposed = false
    let socket: WebSocket | null = null
    let reconnect: ReturnType<typeof setTimeout> | undefined
    lastSequence.current = 0; replayGeneration.current += 1
    const generation = replayGeneration.current
    setConnected(false)
    async function backfill() {
      try {
        let after = lastSequence.current
        while (!disposed && generation === replayGeneration.current) {
          const page = await api<ReplayResultsPage>(`/api/replay/sessions/${sessionId}/results?after=${after}&limit=100`)
          for (const item of page.results) {
            if (item.sequence <= lastSequence.current || generation !== replayGeneration.current) continue
            lastSequence.current = item.sequence
            setSession(current => current?.id === sessionId ? { ...current, latest_sequence: item.sequence, latest_result: item.result, processed_days: Math.max(current.processed_days, item.sequence), current_date: item.event_date, progress: item.sequence / current.total_days } : current)
          }
          if (!page.has_more) break
          after = page.next_sequence
        }
      } catch (reason) { if (!disposed) setError(reason instanceof Error ? reason.message : '回放结果补拉失败') }
    }
    function connect() {
      if (disposed) return
      socket = new WebSocket(`${protocol}//${window.location.host}/ws/replay/${sessionId}`)
      socket.onopen = () => { if (disposed) return; setConnected(true); setError(message => message === reconnectNotice ? '' : message); void backfill() }
      socket.onmessage = event => {
        if (disposed) return
        const message = JSON.parse(event.data) as ReplayMessage
        if (message.type === 'replay_reset') { replayGeneration.current += 1; lastSequence.current = 0 }
        if (message.type === 'replay_day') {
          const sequence = message.sequence ?? message.session.latest_sequence ?? 0
          if (sequence && sequence <= lastSequence.current) return
          if (sequence) lastSequence.current = sequence
        }
        setSession(message.session)
      }
      socket.onclose = event => {
        if (disposed) return
        setConnected(false)
        if (event.code === 4401) { window.dispatchEvent(new Event('marketlens:unauthorized')); return }
        if (event.code === 4403 || event.code === 4404) { setError(event.code === 4403 ? '没有订阅此回放的权限' : '回放会话不存在'); return }
        if (event.code === 4429) { setError(event.reason === 'connection_limit' ? '订阅连接已达并发上限，请关闭其他回放页面后刷新重试' : '订阅请求过于频繁，请稍后刷新重试'); return }
        if (event.code === 1013) { setError('订阅服务暂时不可用，请稍后刷新重试；回放结果仍可在恢复后补拉'); return }
        reconnect = setTimeout(connect, 1000)
      }
      socket.onerror = () => { if (!disposed) setError(reconnectNotice) }
    }
    connect()
    return () => { disposed = true; replayGeneration.current += 1; if (reconnect) clearTimeout(reconnect); socket?.close() }
  }, [session?.id])
  async function perform(action: () => Promise<ReplaySession>) {
    if (!user.can_control_replay) { setError('当前账号仅可查看回放，请联系管理员授予分析员权限'); return }
    setBusy(true); setError('')
    try { setSession(await action()) }
    catch (reason) { setError(reason instanceof Error ? reason.message : '回放操作失败') }
    finally { setBusy(false) }
  }
  async function createAndStart() {
    await perform(async () => {
      const created = await post<ReplaySession>('/api/replay/sessions', { start_date: startDate, end_date: endDate, speed, mode })
      setSession(created)
      return post<ReplaySession>(`/api/replay/sessions/${created.id}/start`)
    })
  }
  async function changeSpeed(value: number) { setSpeed(value); if (session) await perform(() => post<ReplaySession>(`/api/replay/sessions/${session.id}/speed`, { speed: value })) }
  const result = session?.latest_result
  const state = result?.state
  const status = session?.status ?? 'pending'
  const shadow = session?.mode === 'flink' ? session.feature_shadow : undefined
  const contract = session?.calculation_contract
  const timing = session?.timing
  const retryCount = session?.event_stats.retry_count ?? 0
  const progress = Math.round((session?.progress ?? 0) * 100)
  return <div className="replay-console">
    {error && <ErrorMessage message={error} onRetry={!calendar ? () => setInitializeAttempt(value => value + 1) : undefined} retryLabel="重新加载回放配置" />}
    {initializing && <p role="status">正在加载回放日历与已有会话…</p>}
    {!user.can_control_replay && <p className="replay-warning">观察者模式，可查看结果和推送，不能创建、暂停或重新开始回放。</p>}
    <div className="replay-intro">
      <h2>回放设置</h2>
      <b>{mode === 'flink' ? '事件时间窗口（Flink）' : mode === 'kafka' ? '事件队列（Kafka）' : '默认直连'} · 非实时行情</b>
    </div>
    <fieldset className="replay-permission" disabled={initializing || !calendar || !user.can_control_replay}>
        <section className="replay-controls" aria-label="历史回放控制">
          <div className="replay-range">
            <label>开始日期<input aria-label="回放开始日期" type="date" min={calendar?.min_date} max={calendar?.max_date} value={startDate} disabled={busy || status === 'running' || status === 'paused'} onChange={event => setStartDate(event.target.value)} /></label><span>至</span>
            <label>结束日期<input aria-label="回放结束日期" type="date" min={calendar?.min_date} max={calendar?.max_date} value={endDate} disabled={busy || status === 'running' || status === 'paused'} onChange={event => setEndDate(event.target.value)} /></label></div>
            <label>投递方式<select aria-label="投递方式" value={mode} disabled={busy || status === 'running' || status === 'paused'} onChange={event => setMode(event.target.value as 'local' | 'kafka' | 'flink')}>
              <option value="local">本地直连</option>
              <option value="kafka" disabled={!kafkaStatus?.enabled}>Kafka 事件队列{kafkaStatus?.enabled ? '' : '（未启用）'}</option>
              <option value="flink" disabled={!kafkaStatus?.enabled || !flinkStatus?.enabled}>Flink 事件时间窗口{kafkaStatus?.enabled && flinkStatus?.enabled ? '' : '（未启用）'}</option></select></label>
            <label className="replay-speed">播放速度<select aria-label="回放速度" value={speed} disabled={busy} onChange={event => void changeSpeed(Number(event.target.value))}>{speeds.map(value =>
              <option key={value} value={value}>{value}×</option>)}</select></label>
          <div className="replay-buttons">
            {status !== 'running' && status !== 'paused' && <button className="replay-primary" disabled={busy || !startDate || !endDate} onClick={() => session?.status === 'pending' ? void perform(() => post(`/api/replay/sessions/${session.id}/start`)) : void createAndStart()}>{session?.status === 'pending' ? '启动此会话' : '开始回放'}</button>}
            {status === 'running' && <button className="replay-primary" disabled={busy} onClick={() => session && void perform(() => post(`/api/replay/sessions/${session.id}/pause`))}>暂停</button>}
            {status === 'paused' && <button className="replay-primary" disabled={busy} onClick={() => session && void perform(() => post(`/api/replay/sessions/${session.id}/resume`))}>继续</button>}
            {session && <button disabled={busy} onClick={() => void perform(() => post(`/api/replay/sessions/${session.id}/restart`))}>从头重开</button>}</div>
        </section>
        <p className="method-note">{channelHints[mode]}</p>
    </fieldset>

    <section className="replay-progress" aria-label="回放进度" aria-live="polite">
      <div className="replay-progress-head">
        <div>
          <span className={`replay-status ${status}`}>{statusNames[status]}</span>
          <strong>{session?.current_date ?? '尚未开始'}</strong>
          {session && <span>{channelNames[session.mode]}</span>}
          <small className={connected ? 'is-connected' : ''}>{connected ? '结果推送已连接' : '等待结果推送连接'}</small>
        </div>
        <b>{session ? `${session.processed_days} / ${session.total_days} 个交易日` : '请选择回放范围'}</b>
      </div>
      <div className="replay-track" role="progressbar" aria-label="交易日完成比例" aria-valuenow={progress}>
        <i style={{ width: `${(session?.progress ?? 0) * 100}%` }} />
      </div>
      {session?.recovery && session.recovery.state !== 'none' && <p className={session.recovery.state === 'failed' ? 'replay-warning' : undefined}>
        {recoveryNames[session.recovery.state]} · 第 {session.recovery.count} 次
      </p>}
      {retryCount > 0 && <p className="replay-warning">消费已重试 {retryCount} 次</p>}
      {shadow && (shadow.mismatched > 0 || (shadow.python_fallback ?? 0) > 0) &&
        <p className="replay-warning" role="status">
          {shadow.mismatched > 0 && <span>Flink 特征有差异 {shadow.mismatched} 日</span>}
          {(shadow.python_fallback ?? 0) > 0 && <span>Python 回退 {shadow.python_fallback} 日</span>}
        </p>}
    </section>
    {session?.error && <ErrorMessage message={session.error} />}

    {result ? <>
      <div className="metrics">
        <Metric label="当日市场状态" value={state?.label ?? '历史特征准备中'} detail={state ? `${confidenceLabel} ${percent(state.confidence)}` : '有效历史不足时不强行识别'} featured />
        <Metric label="年化波动率" value={result.features.volatility === undefined ? '—' : percent(result.features.volatility)} />
        <Metric label="中期动量" value={result.features.momentum === undefined ? '—' : percent(result.features.momentum)} tone={directionTone(result.features.momentum)} />
        <Metric label="当日新增预警" value={result.alerts.length} /></div>
      <Panel title="当日新增预警" className="table-panel">{result.alerts.length ? <AlertList alerts={result.alerts} compact /> : <div className="empty">当前事件日没有新增预警</div>}</Panel>
    </> : <div className="replay-empty"><h3>等待第一批历史数据</h3></div>}

    {session && <section className="replay-review" aria-label="回放复核" key={session.id}>
      {result && <ReplayDetail title="当日输入与模型证据" summary={`${result.input_records} 条行情 · ${result.observed_assets.length} 个资产`}>
        <dl className="replay-facts">
          <div><dt>事件时间</dt><dd>{result.event_time}</dd></div>
          <div><dt>可见输入范围</dt><dd>{result.input_start} 至 {result.input_end}</dd></div>
          <div><dt>当日新增行情</dt><dd>{result.input_records} 条 · {result.observed_assets.length} 个资产</dd></div>
          <div><dt>模型版本</dt><dd>{result.model_version}</dd></div>
          <div><dt>训练数据截至</dt><dd>{state?.trained_through ?? '尚未进入识别阶段'}</dd></div>
          <div><dt>实际处理时间</dt><dd>{new Date(result.replay_time).toLocaleString('zh-CN')}</dd></div>
        </dl>
        <section>
          <h3>当日特征</h3>
          <p className="method-note">“—”表示历史窗口不足或无法计算，不代表 0</p>
          <div className="replay-features">{Object.entries(result.features).map(([key, value]) => <div key={key}><span>{featureNames[key] ?? key}</span><strong title={value === null ? '当前可见历史不足，暂无法计算' : undefined}>{featureValue(key, value)}</strong></div>)}</div>
        </section>
      </ReplayDetail>}

      {shadow && <ReplayDetail title="Flink 与 Python 逐日核对"
        summary={`${shadow.fed === undefined ? 'Python 计算' : shadow.last_source === 'flink' ? 'Flink 供给' : shadow.last_source === 'python' ? 'Python 供给' : '等待窗口'} · 六列一致 ${shadow.matched} 日 · 未核对 ${shadow.skipped} 日`}>
        <div className="replay-event-stats" aria-label="Flink 六列特征核对" role="group">
          <span>六列一致 <b>{shadow.matched} 日</b></span>
          <span>有差异 <b>{shadow.mismatched} 日</b></span>
          <span title="含预热期、缺少收盘价或无法核对的日期">未核对 <b>{shadow.skipped} 日</b></span>
          {shadow.fed === undefined ? <small>状态与预警仍使用 Python 结果</small> : <>
            <span>Flink 供给 <b>{shadow.fed} 日</b></span>
            <span>Python 回退 <b>{shadow.python_fallback ?? 0} 日</b></span>
            <small>{shadow.last_source
              ? `最近一日状态与预警来源 · ${shadow.last_source === 'flink' ? 'Flink' : 'Python'}`
              : '等待首个已提交窗口'}</small>
          </>}
        </div>
      </ReplayDetail>}

      <ReplayDetail title="会话计算契约" summary={contract ? <><span>输入截至 {contract.input_through}</span><span>查看固定参数与版本</span></> : '旧会话缺少完整计算契约'}>
        {contract ? <dl className="contract-versions">
          <dt>契约版本</dt><dd>{contract.version}</dd>
          <dt>特征版本</dt><dd>{contract.feature_contract.feature_version}</dd>
          <dt>行情输入摘要</dt><dd>{contract.input_version}</dd>
          <dt>输入截至</dt><dd>{contract.input_through}</dd>
          <dt>模型参数</dt><dd>{JSON.stringify(contract.model)}</dd>
          <dt>回放规则参数</dt><dd>{JSON.stringify(contract.alerts)}</dd>
        </dl> : <p>恢复仍依赖原配置与数据，已保存的逐日结果保持原样。</p>}
      </ReplayDetail>

      <ReplayDetail title="投递与消费统计" summary={`${channelNames[session.mode]} · 已消费 ${session.event_stats.consumed_events} 条`}>
        <div className="replay-event-stats">
          <span>投递方式 <b>{channelNames[session.mode]}</b></span>
          <span>已生产 <b>{session.event_stats.produced_events}</b></span>
          <span>已消费 <b>{session.event_stats.consumed_events}</b></span>
          <span>重复跳过 <b>{session.event_stats.duplicate_events}</b></span>
          <span>消费重试 <b>{session.event_stats.retry_count}</b></span>
          <span>位点提交 <b>{session.event_stats.commit_count}</b></span>{session.mode === 'flink' &&
          <span title="只清理由本系统识别、且属于当前会话和运行的旧作业">遗留作业清理 <b>{session.event_stats.stale_jobs_stopped ?? 0}</b></span>}{session.mode === 'flink' && flinkStatus ? <small title={flinkStatus.rest_url}>{flinkStatus.output_topic} · 检查点 {flinkStatus.checkpoint_interval_ms}ms</small> : session.mode === 'kafka' && kafkaStatus ? <small title={kafkaStatus.bootstrap_servers}>{kafkaStatus.topic} · {kafkaStatus.topic_partitions} 个分区</small> : null}
        </div>
      </ReplayDetail>

      {timing && <ReplayDetail title="运行追踪与阶段耗时"
        summary={timing.last_day ? `最近一日 ${milliseconds(timing.last_day.total_ms)} · 逐日平均 ${milliseconds(timing.average_day_ms)}` : '尚未产生逐日计时'}>
        <p className="method-note">服务端处理耗时，不含播放间隔。</p>
        <dl className="replay-facts">
          <div><dt>会话 ID</dt><dd>{session.id}</dd></div>
          <div><dt>运行 ID</dt><dd>{session.run_id ?? '待分配'}</dd></div>
          <div><dt>结果序列</dt><dd>{session.latest_sequence ?? 0}</dd></div>{session.recovery && session.recovery.state !== 'none' && <>
          <div><dt>恢复状态</dt><dd>{recoveryNames[session.recovery.state]} · 第 {session.recovery.count} 次</dd></div>
          <div><dt>模型重建耗时</dt><dd>{milliseconds(session.recovery.rebuild_ms)}</dd></div></>}{session.mode === 'flink' && <>
          <div><dt>Flink 作业 ID</dt><dd>{session.flink_job_id ?? '待分配'}</dd></div>
          <div><dt>Savepoint</dt><dd>{session.savepoint_path ?? '运行停止后生成'}</dd></div></>}
          <div><dt>模型初始化</dt><dd>{milliseconds(timing.engine_start_ms)}</dd></div>
          <div><dt>通道初始化</dt><dd>{milliseconds(timing.pipeline_start_ms)}</dd></div>
          <div><dt>最近一日总耗时</dt><dd>{milliseconds(timing.last_day?.total_ms)}</dd></div>
          <div><dt>逐日平均耗时</dt><dd>{milliseconds(timing.average_day_ms)}</dd></div>
        </dl>
        {timing.last_day ? <div className="replay-event-stats" aria-label="最近一日阶段耗时"><span>输入等待 <b>{milliseconds(timing.last_day.input_ms)}</b></span><span>模型计算 <b>{milliseconds(timing.last_day.model_ms)}</b></span><span>结果确认 <b>{milliseconds(timing.last_day.ack_ms)}</b></span><span>事件日期 <b>{timing.last_day.event_date}</b></span></div> : <div className="empty">尚未产生逐日计时</div>}
        {Object.keys(timing.pipeline).length > 0 && <div className="replay-event-stats" aria-label="通道累计耗时">{Object.entries(timing.pipeline).map(([key, value]) => <span key={key}>{pipelineNames[key] ?? key} <b>{milliseconds(value)}</b></span>)}</div>}
      </ReplayDetail>}
    </section>}
  </div>
}

function ReplayDetail({ title, summary, children }: { title: string; summary: React.ReactNode; children: React.ReactNode }) {
  return <details className="replay-detail">
    <summary><strong>{title}</strong><small>{summary}</small><Icon name="down" /></summary>
    <div className="replay-detail-body">{children}</div>
  </details>
}
