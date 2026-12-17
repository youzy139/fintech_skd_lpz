import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import FeatureAnalysis from './FeatureAnalysis'
import type { Regime } from './types'

type FeatureOption = {
  tooltip: { valueFormatter: (value: unknown) => string }
  series: { data: (number | null)[]; connectNulls: boolean }[]
}
vi.mock('./Chart', () => ({ default: ({ option }: { option: FeatureOption }) => <div>
  <span>历史图表</span>
  <span data-testid="tooltip">{option.series[0].data.map(value => option.tooltip.valueFormatter(value)).join(' / ')}</span>
  <span data-testid="connect-nulls">{String(option.series[0].connectNulls)}</span>
</div> }))

const latest: Regime = { date: '2024-05-01', label: '测试', confidence: 0.8, model_version: 'test', trained_through: '2024-04-30', features: {}, contributions: [] }
const metadata = {
  feature_contract: {
    algorithm: 'market-features-v1', schema_version: 1, analysis_start: '2018-01-02', feature_version: 'features-test',
    input: '仅收盘价格', time_basis: '按观测行计算', visibility: '训练排除当日', missing_policy: '不填充',
    features: [
      { name: 'volatility', title: '年化波动率', formula: '市场收益在 7 行窗口内计算。', window: 7, minimum_observations: 7, unit: 'annualized_ratio', model_input: true },
      { name: 'correlation', title: '资产相关性', formula: '各资产对的相关系数均值。', window: 60, minimum_observations: 20, unit: 'coefficient', model_input: true },
      { name: 'sample_count', title: '有效收益资产数', formula: '当行有效收益的资产数量。', window: 1, minimum_observations: 2, unit: 'assets', model_input: false },
    ],
  },
  model_parameters: { volatility_window: 7 }, input_version: 'input-test', data_version: 'catalog-test', state_model_version: 'test',
}

afterEach(() => { cleanup(); vi.unstubAllGlobals() })

describe('特征口径', () => {
  it('展示服务端实际窗口与输入版本', async () => {
    vi.stubGlobal('fetch', vi.fn(async (path: string) => ({ ok: true, json: async () => path.endsWith('/latest') ? latest : metadata })))
    render(<FeatureAnalysis states={[latest]} latest={latest} />)
    expect(await screen.findByText('市场收益在 7 行窗口内计算。')).toBeInTheDocument()
    expect(screen.getByText('7 行')).toBeVisible()
    expect(screen.getByText('查看版本与输入摘要')).not.toBeVisible()
    fireEvent.click(screen.getByText('计算与来源'))
    expect(screen.getByText('查看版本与输入摘要')).toBeVisible()
    expect(screen.getByText('input-test')).not.toBeVisible()
    fireEvent.click(screen.getByText('查看版本与输入摘要'))
    expect(screen.getByText('input-test')).toBeVisible()
    expect(screen.getByText('2018-01-02')).toBeVisible()
    expect(screen.getByText('仅收盘价格')).toBeVisible()
    expect(screen.queryByText(/20 日窗口/)).not.toBeInTheDocument()
  })

  it('随图表切换口径和单位，缺失值保持断点，其他指标可展开核对', async () => {
    const values = { ...latest, features: { volatility: 0.19435788923024, correlation: 0.1483, sample_count: 19 } }
    vi.stubGlobal('fetch', vi.fn(async (path: string) => ({ ok: true, json: async () => path.endsWith('/latest') ? values : metadata })))
    render(<FeatureAnalysis states={[{ ...latest, date: '2024-04-30' }, values]} latest={values} />)
    await screen.findByText('市场收益在 7 行窗口内计算。')
    expect(screen.getByTestId('tooltip')).toHaveTextContent('— / 19.44%')
    expect(screen.getByTestId('connect-nulls')).toHaveTextContent('false')
    fireEvent.change(screen.getByLabelText('历史特征'), { target: { value: 'correlation' } })
    expect(screen.getByTestId('tooltip')).toHaveTextContent('— / 0.148')
    expect(screen.getByText('各资产对的相关系数均值。')).toBeVisible()
    expect(screen.queryByText('市场收益在 7 行窗口内计算。')).not.toBeInTheDocument()
    fireEvent.change(screen.getByLabelText('历史特征'), { target: { value: 'sample_count' } })
    expect(screen.getByTestId('tooltip')).toHaveTextContent('— / 19 个')
    expect(screen.getByText('仅供展示')).toBeVisible()
    fireEvent.click(screen.getByText('全部指标口径'))
    expect(await screen.findByText('市场收益在 7 行窗口内计算。')).toBeVisible()
  })

  it('元数据失败保留图表并支持重试', async () => {
    let failed = false
    const fetch = vi.fn(async (path: string) => {
      if (path.endsWith('/metadata') && !failed) { failed = true; return { ok: false, status: 503, json: async () => ({ detail: '特征定义暂不可用' }) } }
      return { ok: true, json: async () => path.endsWith('/latest') ? latest : metadata }
    })
    vi.stubGlobal('fetch', fetch)
    render(<FeatureAnalysis states={[latest]} latest={latest} />)
    expect(await screen.findByText('特征定义暂不可用')).toBeInTheDocument()
    expect(screen.getByText('历史图表')).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: /重试/ }))
    expect(await screen.findByText('市场收益在 7 行窗口内计算。')).toBeInTheDocument()
  })

  it('使用最新特征接口数值，故障时说明显示数据的日期并支持重试', async () => {
    let fail = true
    vi.stubGlobal('fetch', vi.fn(async (path: string) => {
      if (path.endsWith('/latest')) return fail ? { ok: false, status: 503, json: async () => ({ detail: '特征读取失败' }) } : { ok: true, json: async () => ({ ...latest, date: '2024-05-02', features: { momentum: 0.123 } }) }
      return { ok: true, json: async () => metadata }
    }))
    render(<FeatureAnalysis states={[latest]} latest={latest} />)
    expect(await screen.findByRole('alert')).toHaveTextContent('2024-05-01')
    expect(screen.getByText('历史图表')).toBeInTheDocument()
    fail = false
    fireEvent.click(screen.getByRole('button', { name: /重试/ }))
    expect(await screen.findByText('12.30%')).toBeInTheDocument()
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
  })
})
