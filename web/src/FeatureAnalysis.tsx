import { useCallback, useEffect, useMemo, useState } from 'react'
import { api } from './api'
import Chart from './Chart'
import { chartAxis, chartColors, chartGrid } from './chartTheme'
import { directionTone, numeric, percent } from './format'
import { featureNames } from './labels'
import { ErrorMessage, Loading, Metric, Panel } from './ui'
import type { FeatureDefinition, FeatureMetadata, LatestFeatures, Regime } from './types'

const unitNames: Record<string, string> = {
  log_return: '对数收益（%）', annualized_ratio: '年化比率（%）', ratio: '比率（%）', coefficient: '相关系数', assets: '个资产',
}
const defaultUnits: Record<string, string> = {
  market_return: 'log_return', volatility: 'annualized_ratio', momentum: 'ratio', trend: 'ratio', correlation: 'coefficient', sample_count: 'assets',
}

function displayFeature(value: unknown, unit: string) {
  if (typeof value !== 'number' || !Number.isFinite(value)) return '—'
  if (unit === 'assets') return `${value} 个`
  if (unit === 'coefficient') return numeric(value, 3)
  if (unit === 'annualized_ratio' || unit === 'ratio' || unit === 'log_return') return percent(value)
  return numeric(value, 4)
}

function FeatureSources({ metadata }: { metadata: FeatureMetadata }) {
  const contract = metadata.feature_contract
  const standard = contract.algorithm === 'market-features-v1' && contract.schema_version === 1
  const [showAll, setShowAll] = useState(false)
  return <div className="feature-reference">
    <details className="panel feature-definitions" onToggle={event => setShowAll(event.currentTarget.open)}>
      <summary><h2>全部指标口径</h2><span>{contract.features.length} 项</span></summary>
      {showAll && <div className="table-wrap">
        <table>
          <thead><tr><th>指标</th><th>计算方法</th><th>窗口</th><th>最少观测</th><th>单位</th><th>模型输入</th></tr></thead>
          <tbody>{contract.features.map(item => <tr key={item.name}>
            <th scope="row">{item.title}</th><td>{item.formula}</td>
            <td>{item.window} 行</td><td>{item.minimum_observations} 个</td>
            <td>{unitNames[item.unit] ?? item.unit}</td><td>{item.model_input ? '是' : '否'}</td>
          </tr>)}</tbody>
        </table>
      </div>}
    </details>
    <details className="panel feature-sources">
      <summary><h2>计算与来源</h2></summary>
      <div className="panel-body">
        <dl className="feature-policy">
          <dt>数据来源</dt><dd>{standard ? '只用收盘价计算价格特征，债券收益率不参与。' : contract.input}</dd>
          <dt>计算窗口</dt><dd>{standard ? '合并所有价格资产的观测日期，每个日期记一行。日频数据无法确认盘中何时可用。' : contract.time_basis}</dd>
          <dt>时间边界</dt><dd>{standard ? '计算特征时使用当天及此前的行情。训练模型时只用当天之前的数据。' : contract.visibility}</dd>
          <dt>缺失处理</dt><dd>{standard ? '缺失价格不补值，跨资产求平均时跳过缺失项。模型输入缺少任一项，当天就不生成特征。' : contract.missing_policy}</dd>
        </dl>
        <details>
          <summary>查看版本与输入摘要</summary>
          <dl className="contract-versions">
            <dt>特征算法</dt><dd>{contract.algorithm}</dd>
            <dt>口径版本</dt><dd>{contract.schema_version ?? '—'}</dd>
            <dt>分析起始日</dt><dd>{contract.analysis_start ?? '—'}</dd>
            <dt>特征版本</dt><dd>{contract.feature_version}</dd>
            <dt>行情输入摘要</dt><dd>{metadata.input_version}</dd>
            <dt>目录数据版本</dt><dd>{metadata.data_version}</dd>
            <dt>状态模型</dt><dd>{metadata.state_model_version ?? '暂无'}</dd>
            <dt>当前参数</dt><dd>{JSON.stringify(metadata.model_parameters)}</dd>
            {standard && <>
              <dt>输入字段</dt><dd>{contract.input}</dd>
              <dt>日期对齐</dt><dd>{contract.time_basis}</dd>
              <dt>数据可见性</dt><dd>{contract.visibility}</dd>
              <dt>缺失值约定</dt><dd>{contract.missing_policy}</dd>
            </>}
          </dl>
        </details>
      </div>
    </details>
  </div>
}

function CurrentFeature({ definition, displayed }: { definition: FeatureDefinition; displayed: LatestFeatures }) {
  return <div className="feature-current" aria-live="polite">
    <div><h3>{definition.title}</h3><span>{definition.model_input ? '参与状态模型' : '仅供展示'}</span></div>
    <div className="feature-reading">
      <strong>{displayFeature(displayed.features[definition.name], definition.unit)}</strong>
      <time>{displayed.date}</time>
    </div>
    <p>{definition.formula}</p>
    <dl>
      <div><dt>计算窗口</dt><dd>{definition.window} 行</dd></div>
      <div><dt>最少观测</dt><dd>{definition.minimum_observations} 个</dd></div>
      <div><dt>单位</dt><dd>{unitNames[definition.unit] ?? definition.unit}</dd></div>
    </dl>
  </div>
}

export default function FeatureAnalysis({ states, latest }: { states: Regime[]; latest: Regime }) {
  const [feature, setFeature] = useState('volatility')
  const [metadata, setMetadata] = useState<FeatureMetadata | null>(null)
  const [current, setCurrent] = useState<LatestFeatures | null>(null)
  const [currentError, setCurrentError] = useState('')
  const [error, setError] = useState('')
  const [attempt, setAttempt] = useState(0)
  const retry = useCallback(() => setAttempt(value => value + 1), [])
  useEffect(() => {
    const controller = new AbortController()
    setError('')
    setCurrentError('')
    void api<FeatureMetadata>('/api/features/metadata', controller.signal).then(result => { if (!controller.signal.aborted) setMetadata(result) }).catch(reason => {
      if (!controller.signal.aborted) setError(reason instanceof Error ? reason.message : '特征定义暂不可用')
    })
    void api<LatestFeatures>('/api/features/latest', controller.signal).then(result => { if (!controller.signal.aborted) setCurrent(result) }).catch(reason => {
      if (!controller.signal.aborted) setCurrentError(reason instanceof Error ? reason.message : '最新特征暂不可用')
    })
    return () => controller.abort()
  }, [attempt])
  const displayed = current ?? latest
  const definition = metadata?.feature_contract.features.find(item => item.name === feature)
  const unit = definition?.unit ?? defaultUnits[feature]
  const title = definition?.title ?? featureNames[feature]
  const history = useMemo(() => states.slice(-500), [states])
  const featureOption = useMemo(() => {
    const values = history.map(item => Number.isFinite(item.features[feature]) ? item.features[feature] : null)
    return {
      grid: { ...chartGrid, left: 66, right: 36 },
      tooltip: { trigger: 'axis' as const, confine: true, valueFormatter: (value: unknown) => displayFeature(value, unit) },
      xAxis: { ...chartAxis, type: 'category' as const, data: history.map(item => item.date), boundaryGap: false, axisLabel: { ...chartAxis.axisLabel, hideOverlap: true } },
      yAxis: {
        ...chartAxis, type: 'value' as const, scale: true, minInterval: unit === 'assets' ? 1 : undefined,
        axisLabel: { ...chartAxis.axisLabel, formatter: (value: number) => displayFeature(value, unit) },
        splitLine: { lineStyle: { color: chartColors.grid } },
      },
      series: [{
        name: title, type: 'line' as const, data: values, showSymbol: values.filter(value => value !== null).length === 1,
        connectNulls: false, itemStyle: { color: chartColors.primary }, lineStyle: { width: 2, color: chartColors.primary },
      }],
    }
  }, [history, feature, unit, title])
  return <div className="feature-analysis">
    {currentError && <ErrorMessage message={`最新特征读取失败（${currentError}）。当前显示最近成功获取的数据（${displayed.date}）。`} onRetry={retry} />}
    <div className="metrics three">{['volatility', 'momentum', 'correlation'].map(key =>
      <Metric key={key} label={featureNames[key]} value={displayFeature(displayed.features[key], defaultUnits[key])}
        tone={key === 'momentum' ? directionTone(displayed.features[key]) : ''} detail={`最新观测日 ${displayed.date}`} />
    )}</div>
    <div className="feature-workspace">
      <Panel title="特征历史走势" className="feature-history" subtitle={`最近 ${history.length} 个状态日 · 缺失处断开`}
        action={<select aria-label="历史特征" value={feature} onChange={event => setFeature(event.target.value)}>
          {Object.entries(featureNames).map(([key, name]) => <option key={key} value={key}>{metadata?.feature_contract.features.find(item => item.name === key)?.title ?? name}</option>)}
        </select>}>
        <Chart option={featureOption} label={`${title}历史变化`} />
      </Panel>
      <Panel title="指标口径" className="feature-glossary">
        {error ? <ErrorMessage message={error} onRetry={retry} />
          : !metadata ? <Loading>正在加载特征定义…</Loading>
          : definition ? <CurrentFeature definition={definition} displayed={displayed} />
          : <div className="empty">暂无该指标的计算口径</div>}
      </Panel>
    </div>
    {metadata && <FeatureSources metadata={metadata} />}
    <Panel title="特征偏离程度" subtitle="绝对值越大，当前观测与训练期均值相距越远">
      <div className="feature-list">
        {displayed.contributions.map(item => {
          const score = item.standardized
          const valid = typeof score === 'number' && Number.isFinite(score)
          return <div className="feature-row" key={item.feature}>
            <div><span>{featureNames[item.feature] ?? item.feature}</span><strong>{valid ? `${numeric(score, 3)}σ` : '—'}</strong></div>
            <div className="track">{valid && <i className={score < 0 ? 'below' : ''} style={{ width: `${Math.min(100, Math.abs(score) * 35)}%` }} />}</div>
            <small>原始值 {numeric(item.value, 4)}</small>
          </div>
        })}
      </div>
      <p className="method-note">偏离程度反映当前观测在训练期分布中的位置，不能据此判断特征重要性、因果关系或未来收益。</p>
    </Panel>
  </div>
}
