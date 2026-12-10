import { describe, expect, it } from 'vitest'
import { allowedPages, resolvePage } from './navigation'

describe('permission-aware page links', () => {
  it('resolves refresh links and rejects pages outside the account scope', () => {
    expect(resolvePage('#/features', ['market', 'catalog'])).toBe('features')
    expect(resolvePage('#/evaluation', ['market'])).toBe('evaluation')
    expect(resolvePage('#/case', ['market'])).toBe('case')
    expect(resolvePage('#/case', ['catalog'])).toBe('data')
    expect(resolvePage('#/evaluation', ['catalog'])).toBe('data')
    expect(resolvePage('#/replay', ['market'])).toBe('overview')
    expect(resolvePage('#/replay?start=2024-02-01&end=2024-02-02&mode=local', ['market', 'catalog'])).toBe('replay')
    expect(resolvePage('#/overview', ['catalog'])).toBe('data')
    expect(resolvePage('#/unknown', ['market', 'catalog'])).toBe('home')
    expect(allowedPages([])).toEqual([])
  })

  it('routes administration pages by role and preserves direct links', () => {
    expect(resolvePage('#/system', ['market', 'catalog'], 'admin')).toBe('system')
    expect(resolvePage('#/accounts', ['market', 'catalog'], 'observer')).toBe('home')
    expect(allowedPages(['market', 'catalog'], 'analyst')).not.toContain('audit')
    expect(allowedPages([], 'admin')).toEqual(['accounts', 'audit', 'system'])
  })

  it('keeps asset-scoped accounts on authorized series and catalog pages', () => {
    const assets = ['SPX.GI']
    expect(allowedPages(['market', 'catalog'], 'observer', assets)).toEqual(['overview', 'data'])
    expect(resolvePage('#/regimes', ['market', 'catalog'], 'observer', assets)).toBe('overview')
    expect(resolvePage('#/replay', ['market', 'catalog'], 'analyst', assets)).toBe('overview')
    expect(resolvePage('#/unknown', ['market', 'catalog'], 'observer', assets)).toBe('overview')
  })
})
