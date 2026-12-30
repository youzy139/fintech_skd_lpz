import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { afterEach, expect, it, vi } from 'vitest'
import SourceCatalog from './SourceCatalog'

vi.mock('./Chart', () => ({ default: () => <div data-testid="chart" /> }))

const record = { source_id: 'source', source_path: '科技.csv', kind: 'social', record_index: 0, event_date: '2024-01-02', title: '帖子', payload: { text: '记录正文' }, tags: [] }
const file = { id: 'file', kind: 'social', path: '文件.csv', status: 'imported', record_count: 42, error_count: 0, sheets: [], size: 100 }

function page(path: string, total: number, item: (offset: number) => unknown) {
  const params = new URL(path, 'http://localhost').searchParams
  const offset = Number(params.get('offset') ?? 0)
  const limit = Number(params.get('limit') ?? 20)
  return { total, offset, limit, items: [item(offset)] }
}

afterEach(() => { cleanup(); vi.unstubAllGlobals() })

it('uses page numbers and selectable page sizes for files and records', async () => {
  const fetcher = vi.fn((path: string) => {
    let body: unknown
    if (path === '/api/data/summary') body = { total_files: 42, imported_files: 42, total_records: 42, errors: 0, groups: [] }
    else if (path === '/api/data/overview') body = { kind: null, files: 42, records: 42, start_date: '2024-01-01', end_date: '2024-01-02', undated_records: 0, granularity: 'day', trend: [], fields: [] }
    else if (path === '/api/data/facets') body = { topics: [], fields: [] }
    else if (path.startsWith('/api/data/records?')) body = page(path, 42, offset => ({ ...record, record_index: offset, payload: { text: `${offset + 1} 条记录` } }))
    else if (path.startsWith('/api/data/files?')) body = page(path, 42, offset => ({ ...file, id: `file-${offset}`, path: `文件-${offset + 1}.csv` }))
    else throw new Error(`unexpected request: ${path}`)
    return Promise.resolve({ ok: true, status: 200, json: async () => body, headers: { get: () => null } })
  })
  vi.stubGlobal('fetch', fetcher)
  render(<SourceCatalog />)

  expect(await screen.findByText('1 条记录', { selector: 'p' })).toBeInTheDocument()
  const recordSize = screen.getByLabelText('记录每页条数') as HTMLSelectElement
  expect(Array.from(recordSize.options).map(option => option.value)).toEqual(['10', '20', '50', '100'])
  expect(screen.getByText('共 42 条 · 第 1 / 3 页')).toBeInTheDocument()
  fireEvent.click(screen.getByRole('button', { name: '第 2 页记录' }))
  expect(await screen.findByText('21 条记录', { selector: 'p' })).toBeInTheDocument()
  expect(fetcher).toHaveBeenCalledWith('/api/data/records?offset=20&limit=20', expect.anything())
  fireEvent.change(screen.getByLabelText('记录每页条数'), { target: { value: '10' } })
  expect(await screen.findByText('1 条记录', { selector: 'p' })).toBeInTheDocument()
  expect(screen.getByText('共 42 条 · 第 1 / 5 页')).toBeInTheDocument()
  expect(fetcher).toHaveBeenCalledWith('/api/data/records?offset=0&limit=10', expect.anything())
  fireEvent.click(screen.getByRole('button', { name: '第 5 页记录' }))
  expect(await screen.findByText('41 条记录', { selector: 'p' })).toBeInTheDocument()
  expect(fetcher).toHaveBeenCalledWith('/api/data/records?offset=40&limit=10', expect.anything())

  fireEvent.click(screen.getByText('来源文件与入库核对'))
  expect(await screen.findByText('文件-1.csv')).toBeInTheDocument()
  fireEvent.click(screen.getByRole('button', { name: '第 2 页文件' }))
  expect(await screen.findByText('文件-21.csv')).toBeInTheDocument()
  fireEvent.change(screen.getByLabelText('文件每页条数'), { target: { value: '50' } })
  await waitFor(() => expect(screen.getByText('文件-1.csv')).toBeInTheDocument())
  expect(screen.getByText('共 42 条 · 第 1 / 1 页')).toBeInTheDocument()
  expect(fetcher).toHaveBeenCalledWith('/api/data/files?offset=0&limit=50', expect.anything())
})
