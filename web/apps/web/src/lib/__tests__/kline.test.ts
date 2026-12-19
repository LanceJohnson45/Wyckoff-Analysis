import { afterEach, describe, expect, it, vi } from 'vitest'
import { fetchKlineViaTickFlow } from '../kline'

describe('personal market data', () => {
  afterEach(() => {
    vi.unstubAllEnvs()
    vi.unstubAllGlobals()
    vi.doUnmock('../supabase')
    vi.resetModules()
  })

  it('uses the owner session and never falls back to vendor keys on missing bars', async () => {
    vi.stubEnv('VITE_MARKET_SOURCE', 'postgresql')
    vi.resetModules()
    vi.doMock('../supabase', () => ({ supabase: { auth: {
      getSession: async () => ({ data: { session: { access_token: 'test-token' } } }),
    } } }))
    const request = vi.fn().mockResolvedValue(new Response(null, { status: 404 }))
    vi.stubGlobal('fetch', request)
    const { getUserDataKeys, fetchKlineWithQuality } = await import('../kline')
    expect(await getUserDataKeys('owner')).toEqual({ tickflow: null, tushare: null })
    await expect(fetchKlineWithQuality('600519', { tickflow: 'old', tushare: 'old' }, 'owner')).rejects.toThrow('缺少')
    expect(request).toHaveBeenCalledExactlyOnceWith('/api/market/daily?symbol=600519&count=320', {
      headers: { Authorization: 'Bearer test-token' },
    })
  })
})

describe('kline TickFlow parsing', () => {
  afterEach(() => {
    vi.unstubAllGlobals()
  })

  it('normalizes Unix second timestamps into trading dates', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue({
      ok: true,
      json: () => Promise.resolve({
        data: {
          '603039.SH': {
            timestamp: [1704067200, 1704153600],
            open: [10, 11],
            high: [11, 12],
            low: [9, 10],
            close: [10.5, 11.5],
            volume: [1000, 1200],
          },
        },
      }),
    }))

    const rows = await fetchKlineViaTickFlow('603039', 'tf-test')

    expect(rows.map((row) => row.date)).toEqual(['2024-01-01', '2024-01-02'])
    expect(rows[0]).toMatchObject({ open: 10, close: 10.5, volume: 1000 })
  })
})
