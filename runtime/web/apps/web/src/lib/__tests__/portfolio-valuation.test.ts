import { describe, expect, it, vi } from 'vitest'
import { refreshPortfolioTotalEquity } from '@wyckoff/shared'

function createSupabase() {
  const updates: Record<string, unknown>[] = []
  const rows: Record<string, unknown> = {
    portfolios: { data: { free_cash: 25_000 }, error: null },
    portfolio_positions: {
      data: [{ code: '600519', shares: 10 }, { code: '06881.HK', shares: 1000 }],
      error: null,
    },
    user_settings: { data: { tickflow_api_key: 'key' }, error: null },
  }
  return {
    updates,
    client: {
      from(table: string) {
        let result = rows[table]
        const chain = {
          select: vi.fn(() => chain),
          update: vi.fn((payload: Record<string, unknown>) => {
            updates.push(payload)
            result = { data: [payload], error: null }
            return chain
          }),
          eq: vi.fn(() => chain),
          single: vi.fn(async () => result),
          then(resolve: (value: unknown) => void) { resolve(result) },
        }
        return chain
      },
    },
  }
}

describe('refreshPortfolioTotalEquity', () => {
  it('uses database closes only and keeps the previous valuation without configured FX', async () => {
    const supabase = createSupabase()
    const fetch = vi.fn()
    const bar = { date: '2026-12-16', open: 10, high: 10, low: 10, close: 10, volume: 100 }
    const market = vi.fn(async () => ({ '600519': [bar], '06881.HK': [bar] }))
    const deps = { supabase: supabase.client as never, fetch, market }
    expect((await refreshPortfolioTotalEquity(deps, 'u1')).ok).toBe(false)
    expect(supabase.updates).toHaveLength(0)
    const result = await refreshPortfolioTotalEquity(deps, 'u1', { cnyRates: { HKD: 0.9 } })
    expect(result).toMatchObject({ ok: true, totalEquity: 34100 })
    expect(fetch).not.toHaveBeenCalled()
  })

  it('uses TickFlow last_price and converts HKD with the official CNY cross rate', async () => {
    const supabase = createSupabase()
    const fetcher = vi.fn(async (input: string | URL | Request) => {
      const url = String(input)
      if (url.includes('/v1/quotes')) {
        return Response.json({
          data: [
            { symbol: '600519.SH', last_price: 1500 },
            { symbol: '06881.HK', last_price: 7.63 },
          ],
        })
      }
      return Response.json([{ base: 'CNY', quote: 'HKD', rate: 1.1627906977 }])
    })

    const result = await refreshPortfolioTotalEquity(
      { supabase: supabase.client as never, fetch: fetcher as never },
      'u1',
      { quoteEndpoint: 'https://api.tickflow.org/v1/quotes' },
    )

    expect(result).toMatchObject({ ok: true, totalEquity: 46_561.8 })
    expect(supabase.updates[0]).toMatchObject({ total_equity: 46_561.8 })
  })

  it('does not overwrite total_equity when any quote is missing', async () => {
    const supabase = createSupabase()
    const fetcher = vi.fn(async (input: string | URL | Request) => {
      if (String(input).includes('/v1/quotes')) return Response.json({ data: [] })
      return Response.json([])
    })

    const result = await refreshPortfolioTotalEquity(
      { supabase: supabase.client as never, fetch: fetcher as never },
      'u1',
    )

    expect(result.ok).toBe(false)
    expect(supabase.updates).toEqual([])
  })
})
