import type { AlertLevel } from './types'

export const featureNames: Record<string, string> = {
  market_return: '市场收益',
  volatility: '年化波动率',
  momentum: '中期动量',
  correlation: '资产相关性',
  trend: '短期趋势',
  sample_count: '有效资产数',
}

export const ruleNames: Record<string, string> = {
  HIGH_VOLATILITY: '高波动',
  HIGH_CORRELATION: '相关性异常',
  REGIME_CHANGE: '状态切换',
}

export const alertLevelNames: Record<AlertLevel, string> = { high: '高级别', medium: '中级别', info: '状态提示' }
export const alertLevelShort: Record<AlertLevel, string> = { high: '高', medium: '中', info: '提示' }
export const alertLevelRank: Record<AlertLevel, number> = { high: 0, medium: 1, info: 2 }
export const confidenceLabel = '聚类接近度'
export const confidenceHint = '按到三个聚类中心的距离权重归一化；三簇等距时为 33.3%，不是预测正确率。'
export const confidenceFormula = '权重 = exp(-d²/2)，聚类接近度 = 最近簇权重 ÷ 三簇权重之和；不是概率或准确率。'

export const regimeColors = ['#c43d3d', '#3478a7', '#d18a2d', '#238367', '#8563a8']
