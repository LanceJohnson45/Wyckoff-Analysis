import { describe, expect, it, vi } from 'vitest'
import { marketKey } from '../services/market-reader'
import { marketRoutes } from './market'

vi.mock('@supabase/supabase-js', () => ({
  createClient: () => ({ auth: { getUser: async (id: string) => ({ data: { user: { id } } }) } }),
}))

function daily(token: string, query: string, rows = false) {
  const MARKET = vi.fn(async () => rows ? { 'AAPL.US': [{ date: '2026-12-10', close: 10 }] } : {})
  const response = marketRoutes.request(`/daily?${query}`, {
    headers: token ? { Authorization: `Bearer ${token}` } : {},
  }, { OWNER_USER_ID: 'owner', SUPABASE_URL: 'https://example.invalid', SUPABASE_ANON_KEY: 'test', MARKET })
  return { MARKET, response }
}

describe('private daily bars', () => {
  it.each(['', 'someone-else'])('rejects unauthorized users before querying (%s)', async (token) => {
    const { MARKET, response } = daily(token, 'symbol=AAPL.US')
    expect((await response).status).toBe(401)
    expect(MARKET).not.toHaveBeenCalled()
  })
  it.each(['symbol=AAPL,MSFT', 'symbol=AAPL&count=731', 'symbol=AAPL&count=0'])('rejects %s', async (query) => {
    const { MARKET, response } = daily('owner', query)
    expect((await response).status).toBe(400)
    expect(MARKET).not.toHaveBeenCalled()
  })
  it('distinguishes missing bars from an authenticated response', async () => {
    expect((await daily('owner', 'symbol=AAPL.US').response).status).toBe(404)
    const { MARKET, response } = daily('owner', 'symbol=AAPL.US&count=1', true)
    const result = await response
    expect(result.status).toBe(200)
    expect(result.headers.get('Cache-Control')).toContain('no-store')
    expect(await result.json()).toEqual({ source: 'postgresql', data: [{ date: '2026-12-10', close: 10 }] })
    expect(MARKET).toHaveBeenCalledWith(['AAPL.US'], 1)
  })
  it('maps share classes and keeps indices separate', () => {
    expect(marketKey('BRK.B.US')).toBe('US:BRK-B')
    expect(marketKey('00700.HK')).toBe('HK:0700.HK')
    expect(marketKey('000001.SH')).toBe('INDEX:CN:000001')
    expect(marketKey('000001.SZ')).toBe('000001')
    expect(marketKey('399300.SZ')).toBe('INDEX:CN:399300')
  })
})
