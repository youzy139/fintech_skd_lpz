import { useCallback, useEffect, useState } from 'react'
import { api } from './api'
import { ApiPerformancePanel, type ApiPerformanceReport } from './ApiPerformancePanel'
import { ComputationPerformancePanel, type ComputationPerformanceReport } from './ComputationPerformancePanel'
import { FeatureCachePerformancePanel, type FeatureCachePerformanceReport } from './FeatureCachePerformancePanel'
import { FeatureVisibleProfilesPanel, type FeatureVisibleProfilesReport } from './FeatureVisibleProfilesPanel'
import { PagePerformancePanel, type PagePerformanceReport } from './PagePerformancePanel'
import { ErrorMessage, Metric, Panel } from './ui'

type Check = { name: string; status: 'ok' | 'disabled' | 'unavailable'; latency_ms: number | null; probe?: string; error_type?: string }
type Circuit = { state: 'closed' | 'open' | 'half_open'; consecutive_failures: number; short_circuits: number; recovery_timeout_seconds: number }
type FeatureCache = { enabled?: boolean; status?: string; date?: string; validated_hits?: number; fallbacks?: number; rejected?: number; shared?: { errors: number; ttl_seconds: number; circuit: Circuit } | null }
type Report = { status: 'ok' | 'degraded'; generated_at: string; checks: Check[]; governance: { mode: string; circuit: Circuit }; catalog_cache?: { hits: number; misses: number; errors: number; circuit: Circuit | null; local?: { enabled: boolean; hits?: number; misses?: number; entries?: number; max_entries?: number; evictions?: number; expirations?: number }; shared?: { enabled: boolean; hits?: number; misses?: number; writes?: number; errors?: number } } }
const names: Record<string, string> = { mysql: 'MySQL 元数据', clickhouse: 'ClickHouse 主读', redis: 'Redis 共享状态', minio: 'MinIO 原始对象', kafka: 'Kafka 事件通道', flink: 'Flink 窗口集群' }
const statuses = { ok: '正常', disabled: '未启用', unavailable: '不可用' }
const circuits = { closed: '闭合', open: '熔断中', half_open: '恢复探测中' }
function CircuitStatus({ title, circuit }: { title: string; circuit: Circuit }) { return <Metric label={title} value={circuits[circuit.state]} tone={circuit.state === 'open' ? 'risk' : ''} detail={`连续失败 ${circuit.consecutive_failures} · 短路 ${circuit.short_circuits} 次 · ${circuit.recovery_timeout_seconds}s 后探测`} /> }

export function SystemStatus() {
  const [report, setReport] = useState<Report | null>(null)
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(true)
  const [featureCache, setFeatureCache] = useState<FeatureCache | null>(null)
  const [apiPerformance, setApiPerformance] = useState<ApiPerformanceReport | null>(null)
  const [apiPerformanceError, setApiPerformanceError] = useState('')
  const [performance, setPerformance] = useState<ComputationPerformanceReport | null>(null)
  const [performanceError, setPerformanceError] = useState('')
  const [featurePerformance, setFeaturePerformance] = useState<FeatureCachePerformanceReport | null>(null)
  const [featurePerformanceError, setFeaturePerformanceError] = useState('')
  const [featureProfiles, setFeatureProfiles] = useState<FeatureVisibleProfilesReport | null>(null)
  const [featureProfilesError, setFeatureProfilesError] = useState('')
  const [pagePerformance, setPagePerformance] = useState<PagePerformanceReport | null>(null)
  const [pagePerformanceError, setPagePerformanceError] = useState('')
  const load = useCallback(async (signal?: AbortSignal) => {
    setBusy(true); setError('')
    try {
      const next = await api<Report & { feature_cache?: FeatureCache }>('/api/system/dependencies', signal)
      setReport(next)
      setFeatureCache(next.feature_cache ?? null)
      setPerformance(null)
      setPerformanceError('')
      try { setPerformance(await api<ComputationPerformanceReport>('/api/system/computation-performance', signal)) }
      catch (reason) { if (!signal?.aborted) setPerformanceError(reason instanceof Error ? reason.message : '计算性能报告不可用') }
      setApiPerformance(null)
      setApiPerformanceError('')
      try { setApiPerformance(await api<ApiPerformanceReport>('/api/system/api-performance', signal)) }
      catch (reason) { if (!signal?.aborted) setApiPerformanceError(reason instanceof Error ? reason.message : 'API 性能报告不可用') }
      setFeaturePerformance(null)
      setFeaturePerformanceError('')
      try { setFeaturePerformance(await api<FeatureCachePerformanceReport>('/api/system/feature-cache-performance', signal)) }
      catch (reason) { if (!signal?.aborted) setFeaturePerformanceError(reason instanceof Error ? reason.message : 'Redis 热特征性能报告不可用') }
      setFeatureProfiles(null)
      setFeatureProfilesError('')
      try { setFeatureProfiles(await api<FeatureVisibleProfilesReport>('/api/system/feature-visible-profiles', signal)) }
      catch (reason) { if (!signal?.aborted) setFeatureProfilesError(reason instanceof Error ? reason.message : '热特征性能档位报告不可用') }
      setPagePerformance(null)
      setPagePerformanceError('')
      try { setPagePerformance(await api<PagePerformanceReport>('/api/system/page-performance', signal)) }
      catch (reason) { if (!signal?.aborted) setPagePerformanceError(reason instanceof Error ? reason.message : '页面加载性能报告不可用') }
    }
    catch (reason) { if (!signal?.aborted) setError(reason instanceof Error ? reason.message : '无法加载依赖状态') }
    finally { if (!signal?.aborted) setBusy(false) }
  }, [])
  useEffect(() => { const controller = new AbortController(); void load(controller.signal); return () => controller.abort() }, [load])
  return <div className="account-page"><div className="admin-heading"><div><h2>系统运行监控</h2><p>独立探测各依赖的真实连接与响应；未启用不代表故障，探测结果不改变业务数据。</p></div><button disabled={busy} onClick={() => void load()}>{busy ? '正在探测…' : '重新探测'}</button></div>
    {error && <ErrorMessage message={error} />}
    {report && <><p className={`system-summary ${report.status}`} role="status">整体状态：{report.status === 'ok' ? '已启用依赖均正常' : '存在不可用依赖'} · {new Date(report.generated_at).toLocaleString('zh-CN')}</p><div className="metrics three"><CircuitStatus title="共享限流与租约熔断" circuit={report.governance.circuit} />{report.catalog_cache?.circuit && <CircuitStatus title="目录缓存熔断" circuit={report.catalog_cache.circuit} />}<Metric label="限流运行模式" value={report.governance.mode} detail={report.catalog_cache ? `缓存命中 ${report.catalog_cache.hits} · 回源/失败 ${report.catalog_cache.errors}` : '当前入口不持有目录缓存'} /></div>
      <Panel title="依赖探针" subtitle="耗时为本次探测耗时，不代表业务查询的完整延迟" className="table-panel"><div className="table-wrap"><table><thead><tr><th>依赖</th><th>状态</th><th>探测方式</th><th>耗时</th><th>异常类型</th></tr></thead><tbody>{report.checks.map(item => <tr key={item.name}><td>{names[item.name] ?? item.name}</td><td><span className={`status-dot ${item.status}`} />{statuses[item.status]}</td><td>{item.probe ?? '—'}</td><td className="numeric">{item.latency_ms === null ? '—' : `${item.latency_ms.toFixed(1)} ms`}</td><td>{item.error_type ?? '—'}</td></tr>)}</tbody></table></div></Panel>
      {report.catalog_cache?.local && <Panel title="目录缓存分工" subtitle="统计来自实际处理目录查询的数据服务；大偏移分页不进入缓存" className="table-panel"><div className="table-wrap"><table><thead><tr><th>缓存层</th><th>职责</th><th>命中</th><th>未命中/回源</th><th>容量或异常</th></tr></thead><tbody><tr><td>进程内一级缓存</td><td>避免同一实例重复访问共享缓存或显式主存储，短 TTL、有界 LRU</td><td>{report.catalog_cache.local.hits ?? 0}</td><td>{report.catalog_cache.local.misses ?? 0}</td><td>{report.catalog_cache.local.enabled ? `${report.catalog_cache.local.entries ?? 0}/${report.catalog_cache.local.max_entries ?? 0} 项 · 淘汰 ${report.catalog_cache.local.evictions ?? 0} · 过期 ${report.catalog_cache.local.expirations ?? 0}` : '未启用'}</td></tr><tr><td>Redis 二级缓存</td><td>跨实例共享目录结果，数据版本变化自动隔离旧键</td><td>{report.catalog_cache.shared?.hits ?? report.catalog_cache.hits}</td><td>{report.catalog_cache.shared?.misses ?? report.catalog_cache.misses}</td><td>{report.catalog_cache.shared?.enabled ? `异常 ${report.catalog_cache.shared.errors ?? report.catalog_cache.errors} · 熔断 ${report.catalog_cache.circuit ? circuits[report.catalog_cache.circuit.state] : '—'}` : '未启用共享缓存'}</td></tr></tbody></table></div><p className="method-note">{report.catalog_cache.shared?.enabled ? '一级缓存未命中才访问 Redis；Redis 不可用时回源显式主存储，不返回伪造结果。' : '当前仅启用进程内目录缓存，未命中回源显式主存储，不返回伪造结果。'}权限在入口与数据服务先行校验，目录查询键包含数据版本与完整筛选参数。</p></Panel>}
      {featureCache && <Panel title="热特征缓存" subtitle="来自实际特征服务的进程累计统计；当前市场视图与已保存回放分开读取">
        {featureCache.status === 'unavailable' ? <p role="alert">特征缓存监控暂不可用</p> : featureCache.status === 'uninitialized' ? <p>特征尚未初始化</p> : !featureCache.enabled ? <p>Redis 热特征缓存未启用，读取已计算的特征快照。</p> : <><div className="metrics three"><Metric label="有效命中" value={featureCache.validated_hits ?? 0} detail={`特征日期 ${featureCache.date ?? '—'}`} /><Metric label="快照回源" value={featureCache.fallbacks ?? 0} detail={`无效缓存 ${featureCache.rejected ?? 0} 次`} /><Metric label="Redis 异常" value={featureCache.shared?.errors ?? 0} detail={`TTL ${featureCache.shared?.ttl_seconds ?? 0}s`} /></div>{featureCache.shared && <CircuitStatus title="特征缓存熔断" circuit={featureCache.shared.circuit} />}<p className="method-note">键包含特征、行情输入、模型参数/身份、日期和功能域范围；Redis 故障时返回同一已计算快照。当前所有 market 用户共享完整资产范围，尚未实现行级权限。此统计不是延迟达标报告。</p></>}
      </Panel>}
      <FeatureCachePerformancePanel report={featurePerformance} error={featurePerformanceError} />
      <FeatureVisibleProfilesPanel report={featureProfiles} error={featureProfilesError} />
      <ApiPerformancePanel report={apiPerformance} error={apiPerformanceError} />
      <ComputationPerformancePanel report={performance} error={performanceError} />
      <PagePerformancePanel report={pagePerformance} error={pagePerformanceError} />
      <p className="method-note">熔断打开时，普通读取使用受限本地降级；管理、回放控制和连接租约保持失败关闭。恢复探测成功后自动闭合，无需重启服务。</p>
    </>}
  </div>
}
