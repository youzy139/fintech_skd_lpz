import { useId, useRef, useState } from 'react'
import Icon from './Icon'

type FieldKey = 'country' | 'institution' | 'party' | 'sheet' | 'measure'
type Field = { key: FieldKey; label: string; values: { value: string; records: number }[] }
export type Facets = { topics: { tag: string; records: number }[]; fields: Field[] }
export type RecordFilters = {
  query: string
  date: string
  fields: Partial<Record<FieldKey, string>>
  tags: string[]
  match: 'any' | 'all'
}

export const emptyFilters: RecordFilters = { query: '', date: '', fields: {}, tags: [], match: 'any' }

function FieldChoices({ field, value, onSelect }: { field: Field; value?: string; onSelect: (value: string) => void }) {
  const [search, setSearch] = useState('')
  const [limit, setLimit] = useState(40)
  const query = search.trim().toLowerCase()
  const matches = query ? field.values.filter(item => item.value.toLowerCase().includes(query)) : field.values
  return <div className="facet-options">
    <label>
      <Icon name="search" />
      <input type="search" autoFocus value={search} aria-label={`搜索${field.label}`} placeholder={`搜索${field.label}`}
        onChange={event => { setSearch(event.target.value); setLimit(40) }}
        onKeyDown={event => {
          if (event.key === 'Enter' && !event.nativeEvent.isComposing && matches.length === 1) onSelect(matches[0].value)
        }} />
    </label>
    <div className="facet-values">
      <button aria-pressed={!value} onClick={() => onSelect('')}>全部{field.label}</button>
      {matches.slice(0, limit).map(item =>
        <button key={item.value} aria-pressed={item.value === value} onClick={() => onSelect(item.value)}>
          <span>{item.value}</span><small>{item.records.toLocaleString()} 条</small>
        </button>
      )}
      {!matches.length && <span>没有匹配的{field.label}</span>}
      {matches.length > limit && <button className="text-button" onClick={() => setLimit(limit + 40)}>显示更多（剩余 {matches.length - limit} 项）</button>}
    </div>
  </div>
}

type FilterProps = {
  filters: RecordFilters
  facets: Facets | null
  onChange: (filters: RecordFilters) => void
}

export default function CatalogFilters({ filters, facets, onChange }: FilterProps) {
  const [query, setQuery] = useState(filters.query)
  const [date, setDate] = useState(filters.date)
  const [open, setOpen] = useState<FieldKey | null>(null)
  const trigger = useRef<HTMLButtonElement | null>(null)
  const choicesId = useId()
  const fields = facets?.fields.filter(field => field.values.length) ?? []
  const openField = fields.find(field => field.key === open)
  const { tags, match } = filters
  const hasSelection = filters.query || filters.date || tags.length > 0 || Object.keys(filters.fields).length > 0

  function closeField() {
    setOpen(null)
    trigger.current?.focus()
  }
  function selectField(key: FieldKey, value: string) {
    const chosen = { ...filters.fields }
    if (value) chosen[key] = value
    else delete chosen[key]
    onChange({ ...filters, fields: chosen })
  }
  function selectTag(tag: string) {
    const chosen = tags.includes(tag) ? tags.filter(item => item !== tag) : [...tags, tag]
    if (chosen.length <= 5) onChange({ ...filters, tags: chosen })
  }

  return <div className="catalog-filters">
    <form className="catalog-lookup" role="search" aria-label="检索内容" onSubmit={event => {
      event.preventDefault()
      setOpen(null)
      onChange({ ...filters, query: query.trim(), date })
    }}>
      <label className="lookup-query">
        <Icon name="search" />
        <input type="search" aria-label="搜索记录" value={query} onChange={event => setQuery(event.target.value)} placeholder="搜索记录标题" />
      </label>
      <label className="lookup-date">事件日期<input type="date" aria-label="按日期筛选" value={date} onChange={event => setDate(event.target.value)} /></label>
      <button type="submit" className="catalog-submit"><Icon name="search" />查询记录</button>
      <button type="button" onClick={() => { setQuery(''); setDate(''); setOpen(null); onChange(emptyFilters) }}><Icon name="refresh" />重置筛选</button>
    </form>

    {fields.length > 0 && <div className="catalog-condition" onKeyDown={event => {
      if (event.key === 'Escape' && open) closeField()
    }}>
      <h3>字段筛选</h3>
      <div className="facet-controls">
        {fields.map(field =>
          <button className="facet-toggle" key={field.key} aria-expanded={open === field.key}
            aria-controls={open === field.key ? choicesId : undefined} data-filtered={Boolean(filters.fields[field.key])}
            title={filters.fields[field.key] ?? field.label} onClick={event => {
              trigger.current = event.currentTarget
              setOpen(open === field.key ? null : field.key)
            }}>
            <span>{field.label}</span>
            <b>{filters.fields[field.key] ?? '全部'}</b>
            <Icon name="arrow" />
          </button>
        )}
      </div>
      {openField && <div className="facet-panel" id={choicesId}>
        <FieldChoices key={openField.key} field={openField} value={filters.fields[openField.key]}
          onSelect={value => { selectField(openField.key, value); closeField() }} />
        <button className="quiet" title="收起字段选项" aria-label="收起字段选项" onClick={closeField}><Icon name="close" /></button>
      </div>}
    </div>}

    {Boolean(facets?.topics.length) && <div className="catalog-condition">
      <h3>主题标签</h3>
      <div className="catalog-topics">
        {facets?.topics.map(item => {
          const chosen = tags.includes(item.tag)
          return <button key={item.tag} aria-pressed={chosen} disabled={tags.length >= 5 && !chosen} onClick={() => selectTag(item.tag)}>
            <span>{item.tag}</span><small>{item.records.toLocaleString()} 条</small>
          </button>
        })}
      </div>
      <div className="catalog-mode">
        <span>已选 {tags.length}/5</span>
        <select aria-label="标签匹配方式" value={match} onChange={event => onChange({ ...filters, match: event.target.value as RecordFilters['match'] })}>
          <option value="any">任一标签（并集）</option>
          <option value="all">全部标签（交集）</option>
        </select>
        {tags.length === 5 && <span role="status">已达到 5 个标签上限</span>}
      </div>
    </div>}

    {hasSelection && <div className="catalog-applied" aria-label="已生效的筛选条件">
      <strong>已筛选</strong>
      {filters.query && <button aria-label="清除标题筛选" onClick={() => { setQuery(''); onChange({ ...filters, query: '' }) }}>标题含 {filters.query}<Icon name="close" /></button>}
      {filters.date && <button aria-label="清除日期筛选" onClick={() => { setDate(''); onChange({ ...filters, date: '' }) }}>{filters.date}<Icon name="close" /></button>}
      {fields.map(field => filters.fields[field.key] && <button key={field.key} aria-label={`清除${field.label}筛选`} onClick={() => selectField(field.key, '')}>
        {field.label} · {filters.fields[field.key]}<Icon name="close" />
      </button>)}
      {tags.length > 0 && <button aria-label="清除标签筛选" onClick={() => onChange({ ...filters, tags: [] })}>
        当前标签（{match === 'all' ? '全部匹配' : '任一匹配'}）{tags.join('、')}<Icon name="close" />
      </button>}
    </div>}
  </div>
}
