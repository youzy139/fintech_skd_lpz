import { useEffect, useMemo, useState } from 'react'
import Chart from './Chart'
import SourceGovernance from './SourceGovernance'
import FileGovernance from './FileGovernance'
import { api } from './api'
import { chartColors } from './chartTheme'
import { ErrorMessage } from './ui'
import { useAuth } from './Auth'
import CatalogFilters, { emptyFilters, type Facets, type RecordFilters } from './CatalogFilters'
import Pagination, { type PageSize } from './Pagination'
import './source-catalog.css'

type Summary = { total_files: number; imported_files: number; total_records: number; errors: number; groups: { kind: string; files: number; records: number }[] }
type Overview = { kind: string | null; files: number; records: number; start_date: string | null; end_date: string | null; undated_records: number; granularity: 'day' | 'month' | 'year'; trend: { period: string; count: number }[]; fields: { name: string; non_null_count: number }[] }
type SourceFile = { id: string; kind: string; path: string; status: string; record_count: number; error_count: number; sheets: string[]; error?: string; size: number }
type SourceRecord = { source_id: string; source_path: string; kind: string; record_index: number; event_date: string | null; title: string; payload: Record<string, unknown>; tags: string[] }
type Page<T> = { total: number; offset: number; limit: number; items: T[] }
const kindNames: Record<string, string> = { asset: '资产行情', calendar: '宏观日历', commodity: '商品成交', indicator: '脱敏指标', news: '新闻', publication: '公众号', research: '研究摘要', social: '社交媒体' }
const kindDescriptions: Record<string, string> = {
  asset: '股票、债券、商品和汇率的历史行情，用于计算收益、波动、动量与资产联动。',
  calendar: '宏观指标的公布时间、前值、预测值与实际值；记录量不代表经济好坏。',
  commodity: '商品期货日成交额，单位为万亿元，用于观察市场活跃程度。',
  indicator: 'X01–X31 脱敏指标，保留原始 Sheet、日期和序列，不推断未知业务含义。',
  news: '新闻标题与正文的时间序列。当前展示接入结果，尚未计算情绪或市场影响。',
  publication: '公众号文章索引，可按日期、相关方和原文链接追溯。',
  research: '机构研究摘要，包含主要观点、事实依据和关键数据等文本内容。',
  social: '社交媒体帖子及互动信息。当前展示真实帖子，尚未计算情绪倾向。',
}
const fieldNames: Record<string, string> = {
  _sheet: '来源 Sheet', date: '日期', close: '收盘价', yield: '收益率（%）', created_at_twitter: '发帖时间', text: '帖子正文', content: '正文内容', institution: '机构', title: '标题', 日期: '日期', 文章标题: '文章标题', 相关方: '相关方', 链接: '原文链接',
  IndicatorName: '指标名称', OccurDate: '公布日期', OccurTime: '公布时间', HomeCountry: '国家编码', IndicatorFormer: '前值', IndicatorForecast: '预测值', IndicatorFact: '实际值', '成交额（万亿元）': '成交额（万亿元）',
}
const granularityNames = { day: '按日', month: '按月', year: '按年' }
function fieldName(name: string) { const match = /^column_(\d+)$/.exec(name); return match ? `原始第 ${match[1]} 列` : fieldNames[name] ?? name }
function fieldValue(value: unknown) { if (value === null || value === undefined || value === '') return '—'; return typeof value === 'object' ? JSON.stringify(value) : String(value) }
function plainText(value: unknown) { const raw = fieldValue(value); if (raw === '—') return ''; const document = new DOMParser().parseFromString(raw, 'text/html'); return (document.body.textContent ?? '').replace(/\s+/g, ' ').trim() }
function safeUrl(value: unknown) { if (typeof value !== 'string') return null; try { const url = new URL(value); return ['http:', 'https:'].includes(url.protocol) ? url.toString() : null } catch { return null } }

const primaryFields = new Set(['HomeCountry', 'IndicatorName', 'institution', '相关方', '_sheet', 'close', 'yield'])
type CatalogResult<T> = { url: string; value?: T; error?: string }

function useCatalogQuery<T>(url: string | null, attempt: number) {
  const [result, setResult] = useState<CatalogResult<T> | null>(null)
  useEffect(() => {
    setResult(null)
    if (!url) return
    const controller = new AbortController()
    api<T>(url, controller.signal)
      .then(value => { if (!controller.signal.aborted) setResult({ url, value }) })
      .catch(reason => { if (!controller.signal.aborted) setResult({ url, error: reason instanceof Error ? reason.message : '数据查询失败' }) })
    return () => controller.abort()
  }, [url, attempt])
  return result?.url === url ? result : null
}

function recordsUrl(fileId: string | undefined, kind: string, offset: number, limit: number, filters: RecordFilters) {
  const params = new URLSearchParams({ offset: String(offset), limit: String(limit) })
  if (filters.query) params.set('query', filters.query)
  if (filters.date) params.set('date', filters.date)
  filters.tags.forEach(tag => params.append('tags', tag))
  if (filters.tags.length) params.set('match', filters.match)
  for (const [key, value] of Object.entries(filters.fields)) params.set(key, value)
  if (!fileId && kind) params.set('kind', kind)
  const path = fileId ? `/api/data/files/${encodeURIComponent(fileId)}/records` : '/api/data/records'
  return `${path}?${params}`
}

function RecordCard({ record }: { record: SourceRecord }) {
  const [expanded, setExpanded] = useState(false)
  const payload = record.payload
  let title = record.title
  let text = ''
  let fields: [string, unknown][] = []
  let link: string | null = null
  if (record.kind === 'news') { title = fieldValue(payload.column_2) || record.title; text = plainText(payload.column_3) }
  else if (record.kind === 'social') { title = '社交媒体帖子'; text = plainText(payload.text) }
  else if (record.kind === 'research') { text = plainText(payload.content); fields = [['institution', payload.institution]] }
  else if (record.kind === 'publication') { text = plainText(payload.文章标题); fields = [['相关方', payload.相关方]]; link = safeUrl(payload.链接) }
  else fields = Object.entries(payload)
    .filter(([, value]) => typeof value !== 'object')
    .sort(([left], [right]) => Number(primaryFields.has(right)) - Number(primaryFields.has(left)))
    .slice(0, 8)
  const shortText = text.length > 320 ? `${text.slice(0, 320)}…` : text
  const topics = record.tags.filter(tag => !/^(国家编码:|机构:|相关方:|Sheet |收盘价$|收益率$)/.test(tag))
  return <article className="content-record">
    <header>
      <div><span className="record-kind">{kindNames[record.kind] ?? record.kind}</span><h3>{title || '未命名记录'}</h3></div>
      <time>{record.event_date ?? '无日期'}</time>
    </header>
    <small className="record-source" title={record.source_path}>{record.source_path}</small>
    {topics.length > 0 && <div className="record-tags">{topics.map(tag => <span key={tag}>{tag}</span>)}</div>}
    {text && <p className="record-summary">{expanded ? text : shortText}</p>}
    {text.length > 320 && <button className="text-button" onClick={() => setExpanded(!expanded)}>{expanded ? '收起正文' : '展开正文'}</button>}
    {fields.length > 0 && <dl className="record-inline">{fields.map(([name, value]) => <div key={name}><dt>{fieldName(name)}</dt><dd>{fieldValue(value)}</dd></div>)}</dl>}
    {link && <a className="record-link" href={link} target="_blank" rel="noreferrer">打开原文 ↗</a>}
    <details className="raw-fields">
      <summary>核对原始字段</summary>
      <dl className="record-fields">{Object.entries(payload).map(([name, value]) => <div key={name}><dt>{fieldName(name)}</dt><dd>{fieldValue(value)}</dd></div>)}</dl>
    </details>
  </article>
}

function CatalogOverview({ overview }: { overview: Overview }) {
  const [open, setOpen] = useState(false)
  const trendOption = useMemo(() => ({
    grid: { left: 60, right: 22, top: 24, bottom: 42 }, tooltip: { trigger: 'axis' as const },
    xAxis: { type: 'category' as const, data: overview.trend.map(point => point.period), axisLabel: { color: '#77808b', hideOverlap: true }, axisLine: { lineStyle: { color: '#dce0e5' } } },
    yAxis: { type: 'value' as const, splitLine: { lineStyle: { color: chartColors.grid } }, axisLabel: { color: '#77808b' } },
    series: [{ type: 'line' as const, data: overview.trend.map(point => point.count), showSymbol: false, lineStyle: { color: chartColors.primary, width: 2 }, areaStyle: { color: 'rgba(184,53,60,.08)' } }],
  }), [overview])
  const dateRange = overview.start_date ? `${overview.start_date} 至 ${overview.end_date}` : '暂无有日期的记录'
  return <details className="panel catalog-overview" onToggle={event => setOpen(event.currentTarget.open)}>
    <summary>数据记录量趋势与字段目录 <span>{dateRange}</span></summary>
    <div className="panel-body">
      <div className="catalog-numbers">
        <span>来源文件 <b>{overview.files.toLocaleString()}</b></span>
        <span>逻辑记录 <b>{overview.records.toLocaleString()}</b></span>
        <span>无日期记录 <b>{overview.undated_records.toLocaleString()}</b></span>
      </div>
      <p className="catalog-note">{granularityNames[overview.granularity]}统计当前类型的入库记录量，无日期记录不计入趋势。</p>
      {open && (overview.trend.length ? <Chart option={trendOption} className="dataset-chart" label="数据记录量趋势" /> : <div className="empty">当前类型暂无日期趋势</div>)}
      <details className="field-catalog">
        <summary>查看字段目录（{overview.fields.length}）</summary>
        <div>{overview.fields.map(field => <span key={field.name}><b>{fieldName(field.name)}</b><small>{field.non_null_count.toLocaleString()} 条非空</small></span>)}</div>
      </details>
    </div>
  </details>
}

export default function SourceCatalog() {
  const { user } = useAuth()
  const fullScope = user.sources.includes('*')
  const [kind, setKind] = useState('')
  const [selectedFile, setSelectedFile] = useState<SourceFile | null>(null)
  const [qualityFile, setQualityFile] = useState<SourceFile | null>(null)
  const [fileInput, setFileInput] = useState('')
  const [fileQuery, setFileQuery] = useState('')
  const [filePage, setFilePage] = useState(1)
  const [filePageSize, setFilePageSize] = useState<PageSize>(20)
  const [filters, setFilters] = useState(emptyFilters)
  const [recordPage, setRecordPage] = useState(1)
  const [recordPageSize, setRecordPageSize] = useState<PageSize>(20)
  const [rawOpen, setRawOpen] = useState(!fullScope)
  const [attempt, setAttempt] = useState(0)
  const [facetAttempt, setFacetAttempt] = useState(0)
  useEffect(() => { setQualityFile(null) }, [kind, fileQuery, filePage, filePageSize, rawOpen])

  const scope = kind ? `?kind=${encodeURIComponent(kind)}` : ''
  const fileOffset = (filePage - 1) * filePageSize
  const recordOffset = (recordPage - 1) * recordPageSize
  const fileParams = new URLSearchParams({ offset: String(fileOffset), limit: String(filePageSize) })
  if (kind) fileParams.set('kind', kind)
  if (fileQuery) fileParams.set('query', fileQuery)
  const summaryQuery = useCatalogQuery<Summary>(fullScope ? '/api/data/summary' : null, attempt)
  const overviewQuery = useCatalogQuery<Overview>(fullScope ? `/api/data/overview${scope}` : null, attempt)
  const facetQuery = useCatalogQuery<Facets>(fullScope ? `/api/data/facets${scope}` : null, facetAttempt)
  const filesQuery = useCatalogQuery<Page<SourceFile>>(rawOpen ? `/api/data/files?${fileParams}` : null, attempt)
  const recordsQuery = useCatalogQuery<Page<SourceRecord>>(fullScope || selectedFile ? recordsUrl(selectedFile?.id, kind, recordOffset, recordPageSize, filters) : null, attempt)
  const files = filesQuery?.value
  const records = recordsQuery?.value
  const overview = overviewQuery?.value
  const summary = summaryQuery?.value
  const error = summaryQuery?.error || overviewQuery?.error || filesQuery?.error || recordsQuery?.error
  const filePageCount = files ? Math.max(1, Math.ceil(files.total / filePageSize)) : 1
  const recordPageCount = records ? Math.max(1, Math.ceil(records.total / recordPageSize)) : 1
  useEffect(() => { if (files && filePage > filePageCount) setFilePage(filePageCount) }, [files, filePage, filePageCount])
  useEffect(() => { if (records && recordPage > recordPageCount) setRecordPage(recordPageCount) }, [records, recordPage, recordPageCount])

  function applyFilters(next: RecordFilters) {
    setFilters(next)
    setRecordPage(1)
  }
  function selectKind(next: string) {
    if (next === kind && !selectedFile) return
    setKind(next)
    setSelectedFile(null)
    applyFilters(emptyFilters)
    setFilePage(1)
    setFileInput('')
    setFileQuery('')
  }
  function selectFile(file: SourceFile | null) {
    if (file?.id === selectedFile?.id) return
    setSelectedFile(file)
    applyFilters({ ...filters, query: '', date: '' })
  }

  return <div className="source-catalog">
    {error && <ErrorMessage message={error} onRetry={() => setAttempt(value => value + 1)} retryLabel="重试数据查询" />}
    <section className="panel catalog-quick">
      {fullScope && <div className="catalog-kinds" role="group" aria-label="来源类型">
        <button aria-pressed={!kind} onClick={() => selectKind('')}>全部类型</button>
        {summary?.groups.map(group =>
          <button key={group.kind} aria-pressed={kind === group.kind} onClick={() => selectKind(group.kind)}>
            {kindNames[group.kind] ?? group.kind}
            <small>{group.records.toLocaleString()} 条记录</small>
            <small>{group.files.toLocaleString()} 个文件</small>
          </button>
        )}
      </div>}
      <div className="catalog-kind-caption">
        <h2>{fullScope ? kindNames[kind] ?? '全部数据' : '已授权来源'}</h2>
        {!fullScope ? <span>仅限当前账号的授权文件</span>
          : kind ? <span>{kindDescriptions[kind]}</span>
          : <div className="catalog-numbers">
            <span>数据包文件 <b>{summary?.total_files.toLocaleString() ?? '—'}</b></span>
            <span>已入库文件 <b>{summary?.imported_files.toLocaleString() ?? '—'}</b></span>
            <span>逻辑记录 <b>{summary?.total_records.toLocaleString() ?? '—'}</b></span>
            <span>导入异常 <b>{summary?.errors ?? '—'}</b></span>
          </div>}
      </div>
      {facetQuery?.error && <ErrorMessage message={`主题与字段筛选暂不可用（${facetQuery.error}）`} onRetry={() => setFacetAttempt(value => value + 1)} retryLabel="重试筛选项" />}
      {selectedFile && <div className="active-filter">正在只看文件：{selectedFile.path}<button onClick={() => selectFile(null)}>清除文件筛选</button></div>}
      {(fullScope || selectedFile) && <CatalogFilters key={`${kind}/${selectedFile?.id ?? ''}`} filters={filters} facets={facetQuery?.value ?? null} onChange={applyFilters} />}
    </section>

    {overview && <CatalogOverview overview={overview} />}
    {fullScope && <SourceGovernance kind={kind} />}
    <details className="panel raw-files" open={rawOpen} onToggle={event => setRawOpen(event.currentTarget.open)}>
      <summary>来源文件与入库核对</summary>
      <div className="raw-files-body">
        <div className="panel-head">
          <div><h2>原始文件目录</h2><p>每页 {filePageSize} 个文件</p></div>
          <form className="catalog-search" onSubmit={event => { event.preventDefault(); setFilePage(1); setFileQuery(fileInput.trim()) }}>
            <input type="search" value={fileInput} onChange={event => setFileInput(event.target.value)} placeholder="搜索文件名或路径" aria-label="搜索文件名或路径" />
            <button type="submit">搜索</button>
          </form>
        </div>
        {rawOpen && qualityFile && <FileGovernance key={qualityFile.id} sourceId={qualityFile.id} onClose={() => setQualityFile(null)} />}
        <div className="table-wrap">
          <table>
            <thead><tr><th>类型</th><th>来源文件</th><th>状态</th><th>记录数（条）</th><th>Sheet 数</th><th>操作</th></tr></thead>
            <tbody>{files?.items.map(file => <tr key={file.id}>
              <td>{kindNames[file.kind] ?? file.kind}</td>
              <td className="source-path" title={file.path}>{file.path}</td>
              <td><span className={`import-status ${file.status}`}>{file.status === 'imported' ? '已入库' : file.status}</span></td>
              <td className="numeric">{file.record_count.toLocaleString()}</td>
              <td>{file.sheets.length || '—'}</td>
              <td>
                <button className="text-button" aria-pressed={selectedFile?.id === file.id} onClick={() => selectFile(file)}>只看此文件</button>
                <button className="text-button" aria-pressed={qualityFile?.id === file.id} onClick={() => setQualityFile(file)}>质量证据</button>
              </td>
            </tr>)}</tbody>
          </table>
        </div>
        {rawOpen && !filesQuery && <div className="empty">正在读取文件目录…</div>}
        {files && !files.items.length && <div className="empty">当前范围没有匹配文件</div>}
        {files && <Pagination name="文件" page={filePage} pageSize={filePageSize} total={files.total}
          onPageChange={setFilePage} onPageSizeChange={size => { setFilePageSize(size); setFilePage(1) }} />}
      </div>
    </details>

    {(fullScope || selectedFile) && <section className="panel catalog-records-panel">
      <div className="panel-head">
        <div><h2>检索结果</h2><p aria-live="polite">共 {records?.total.toLocaleString() ?? '—'} 条匹配记录</p></div>
        {records && <Pagination name="记录" page={recordPage} pageSize={recordPageSize} total={records.total}
          onPageChange={setRecordPage} onPageSizeChange={size => { setRecordPageSize(size); setRecordPage(1) }} />}
      </div>
      {!recordsQuery ? <div className="empty">正在读取当前页…</div>
        : !records ? <div className="empty">检索失败</div>
        : !records.items.length ? <div className="empty">当前筛选条件下暂无记录</div>
        : <div className="content-records">{records.items.map(record => <RecordCard key={`${record.source_id}-${record.record_index}`} record={record} />)}</div>}
    </section>}
  </div>
}
