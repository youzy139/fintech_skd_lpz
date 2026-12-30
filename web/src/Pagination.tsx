export const PAGE_SIZES = [10, 20, 50, 100] as const
export type PageSize = (typeof PAGE_SIZES)[number]

function numberedPages(current: number, total: number): (number | 'ellipsis')[] {
  if (total <= 7) return Array.from({ length: total }, (_, index) => index + 1)
  if (current <= 4) return [1, 2, 3, 4, 5, 'ellipsis', total]
  if (current >= total - 3) return [1, 'ellipsis', total - 4, total - 3, total - 2, total - 1, total]
  return [1, 'ellipsis', current - 1, current, current + 1, 'ellipsis', total]
}

export default function Pagination({ name, page, pageSize, total, onPageChange, onPageSizeChange }: {
  name: string
  page: number
  pageSize: PageSize
  total: number
  onPageChange: (page: number) => void
  onPageSizeChange: (pageSize: PageSize) => void
}) {
  const pageCount = Math.max(1, Math.ceil(total / pageSize))
  const current = Math.min(Math.max(1, page), pageCount)
  const pages = numberedPages(current, pageCount)
  return <div className="pagination paged-pagination">
    <span className="pagination-summary">共 {total.toLocaleString()} 条 · 第 {current} / {pageCount.toLocaleString()} 页</span>
    <div className="pagination-controls">
      <label className="page-size">每页
        <select aria-label={`${name}每页条数`} value={pageSize} onChange={event => { onPageSizeChange(Number(event.target.value) as PageSize); onPageChange(1) }}>
          {PAGE_SIZES.map(size => <option key={size} value={size}>{size} 条</option>)}
        </select>
      </label>
      <nav aria-label={`${name}分页`}>
        <button aria-label={`首页${name}`} disabled={current === 1} onClick={() => onPageChange(1)}>首页</button>
        <button aria-label={`上一页${name}`} disabled={current === 1} onClick={() => onPageChange(current - 1)}>上一页</button>
        {pages.map((item, index) => item === 'ellipsis'
          ? <span className="pagination-ellipsis" aria-hidden="true" key={`ellipsis-${index}`}>…</span>
          : <button key={item} aria-label={`第 ${item.toLocaleString()} 页${name}`} aria-current={item === current ? 'page' : undefined} onClick={() => onPageChange(item)}>{item.toLocaleString()}</button>)}
        <button aria-label={`下一页${name}`} disabled={current === pageCount} onClick={() => onPageChange(current + 1)}>下一页</button>
        <button aria-label={`末页${name}`} disabled={current === pageCount} onClick={() => onPageChange(pageCount)}>末页</button>
      </nav>
    </div>
  </div>
}
