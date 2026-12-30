import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, expect, it, vi } from 'vitest'
import Pagination from './Pagination'

afterEach(cleanup)

it('shows compact page numbers and selectable sizes for a large result set', () => {
  const onPageChange = vi.fn()
  const onPageSizeChange = vi.fn()
  render(<Pagination name="记录" page={100} pageSize={20} total={1_556_492} onPageChange={onPageChange} onPageSizeChange={onPageSizeChange} />)
  expect(screen.getByText('共 1,556,492 条 · 第 100 / 77,825 页')).toBeInTheDocument()
  expect(screen.getByRole('button', { name: '第 1 页记录' })).toBeInTheDocument()
  expect(screen.getByRole('button', { name: '第 100 页记录' })).toHaveAttribute('aria-current', 'page')
  expect(screen.getByRole('button', { name: '第 77,825 页记录' })).toBeInTheDocument()
  expect(screen.queryByRole('button', { name: '第 50 页记录' })).not.toBeInTheDocument()
  fireEvent.click(screen.getByRole('button', { name: '下一页记录' }))
  expect(onPageChange).toHaveBeenCalledWith(101)
  const size = screen.getByLabelText('记录每页条数') as HTMLSelectElement
  expect(Array.from(size.options).map(option => option.value)).toEqual(['10', '20', '50', '100'])
  fireEvent.change(size, { target: { value: '100' } })
  expect(onPageSizeChange).toHaveBeenCalledWith(100)
  expect(onPageChange).toHaveBeenLastCalledWith(1)
})
