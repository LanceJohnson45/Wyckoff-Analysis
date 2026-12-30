import { beforeEach, describe, expect, it, vi } from 'vitest'
import { marketKey } from '../services/market-reader'
import { marketRoutes, readPatternReview, readScreenReport } from './market'
import type { DailyMarketReader } from '@wyckoff/shared'

vi.mock('@supabase/supabase-js', () => ({
  createClient: () => ({ auth: { getUser: async (id: string) => ({ data: { user: { id } } }) } }),
}))

const readReport = vi.hoisted(() => vi.fn())
vi.mock('node:fs/promises', () => ({ readFile: readReport, readdir: async () => ['us-2026-12-15.json', 'next.json'] }))

beforeEach(() => { readReport.mockReset() })

describe('private review', () => {
  const MARKET = vi.fn(async () => ({
    'SPY.US': [10, 11, 12, 13, 14, 15].map((close, i) => ({ date: `2026-12-${10 + i}`, close })),
    'A.US': [{ date: '2026-12-10', close: 10 }, { date: '2026-12-14', close: 12 }],
  }))
  const request = (path: string, token = 'owner') => marketRoutes.request(path, {
    headers: { Authorization: `Bearer ${token}` },
  }, { OWNER_USER_ID: 'owner', SUPABASE_URL: 'https://example.invalid', SUPABASE_ANON_KEY: 'test', MARKET })

  it('rejects unauthorized users and invalid dates before reading reports', async () => {
    expect((await request('/review', 'other')).status).toBe(401)
    expect((await request('/review?date=../file')).status).toBe(400)
    expect(MARKET).not.toHaveBeenCalled()
  })
  it('does not fill missing fifth-session prices with an earlier quote', async () => {
    readReport.mockResolvedValueOnce(JSON.stringify({
      ok: true, market: 'us', universe_symbol_count: 2, quote_count: 2, selected_count: 2, fetched_count: 2,
      fetch_stats: { as_of: '2026-12-10', source: 'postgresql', missing_quotes: 0 },
      metrics: { layer1: 2, layer2: 2, layer3: 2, total_hits: 2, benchmark_symbol: 'SPY.US', sector_coverage: 0 },
      top_candidates: ['A.US', 'SPY.US'].map(symbol => ({ symbol, name: '', triggers: [], raw_triggers: [], score: 1 })),
    }))
    const response = await request('/review')
    expect(response.status).toBe(200)
    expect(await response.json()).toMatchObject({
      dates: ['2026-12-10'], asOf: '2026-12-10', through: '2026-12-15',
      rows: [{ symbol: 'A.US', initial: 10, last: null }, { symbol: 'SPY.US', initial: 10, last: 15 }],
    })
  })
})

describe('latest US close screen', () => {
  const fetchScreen = (token: string) => marketRoutes.request('/us-screen', {
    headers: { Authorization: `Bearer ${token}` },
  }, { OWNER_USER_ID: 'owner', SUPABASE_URL: 'https://example.invalid', SUPABASE_ANON_KEY: 'test' })

  it('only reads after owner authentication and rejects malformed reports', async () => {
    expect((await fetchScreen('another')).status).toBe(401)
    expect(readReport).not.toHaveBeenCalled()
    readReport.mockResolvedValueOnce('{}')
    expect((await fetchScreen('owner')).status).toBe(503)
  })

  it('projects partial coverage and strips local paths and internal scores', async () => {
    readReport.mockResolvedValueOnce(JSON.stringify({
      ok: true, market: 'us', symbol_file: '/private', universe_symbol_count: 10, quote_count: 2,
      selected_count: 2, fetched_count: 1, fetch_stats: { as_of: '2026-12-16', source: 'postgresql', missing_quotes: 8 },
      metrics: { layer1: 1, layer2: 1, layer3: 1, total_hits: 2, benchmark_symbol: 'SPY.US', sector_coverage: 0 },
      top_candidates: [{ symbol: 'A.US', name: 'A', triggers: ['test'], raw_triggers: ['a', 'b'], score: 90 }],
    }))
    const response = await fetchScreen('owner')
    expect(response.status).toBe(200)
    const projection = await response.json()
    expect(projection).toMatchObject({ fetch_stats: { missing_quotes: 8 }, top_candidates: [{ symbol: 'A.US' }] })
    expect(JSON.stringify(projection)).not.toMatch(/private|score/)
  })
})

describe('A 股收盘筛选', () => {
  const fetchCn = (token: string) => marketRoutes.request('/cn-screen', {
    headers: { Authorization: `Bearer ${token}` },
  }, { OWNER_USER_ID: 'owner', SUPABASE_URL: 'https://example.invalid', SUPABASE_ANON_KEY: 'test' })

  const cnReport = (overrides: Record<string, unknown> = {}) => JSON.stringify({
    ok: true, market: 'cn', universe_symbol_count: 10, quote_count: 9,
    selected_count: 9, fetched_count: 8, fetch_stats: { as_of: '2026-12-18', source: 'postgresql', missing_quotes: 1 },
    metrics: { layer1: 5, layer2: 3, layer3: 3, total_hits: 1, benchmark_symbol: '000300.SH', sector_coverage: 0 },
    top_candidates: [{ symbol: '600519', name: '贵州茅台', triggers: ['SOS'], raw_triggers: ['sos'], priority_score: 88 }],
    ...overrides,
  })

  it('serves the CN report and refuses a US report on the CN endpoint', async () => {
    readReport.mockResolvedValueOnce(cnReport())
    const response = await fetchCn('owner')
    expect(response.status).toBe(200)
    expect(await response.json()).toMatchObject({ market: 'cn', top_candidates: [{ symbol: '600519' }] })

    readReport.mockResolvedValueOnce(cnReport({ market: 'us' }))
    expect((await fetchCn('owner')).status).toBe(503)
  })

  it('keeps the score for the chat tool while the HTTP projection strips it', async () => {
    readReport.mockResolvedValueOnce(cnReport())
    const detail = await readScreenReport('cn')
    expect(detail?.top_candidates[0]).toMatchObject({ symbol: '600519', priority_score: 88 })

    readReport.mockResolvedValueOnce(cnReport())
    const projection = await (await fetchCn('owner')).json()
    expect(JSON.stringify(projection)).not.toContain('priority_score')
  })

  it('builds the chat review from the report and the CN bars', async () => {
    const bars = vi.fn(async (symbols: string[]) => Object.fromEntries(symbols.map(symbol => [symbol, [
      { date: '2026-12-16', open: 10, high: 10, low: 10, close: 10, volume: 1 },
      { date: '2026-12-17', open: 11, high: 11, low: 11, close: 11, volume: 1 },
      { date: '2026-12-18', open: 12, high: 12, low: 12, close: 12, volume: 1 },
    ]]))) as unknown as DailyMarketReader
    readReport.mockResolvedValueOnce(cnReport({
      fetch_stats: { as_of: '2026-12-16', source: 'postgresql', missing_quotes: 0 },
      metrics: { layer1: 1, layer2: 1, layer3: 1, total_hits: 1, benchmark_symbol: '000300.SH', sector_coverage: 0 },
      top_candidates: [{ symbol: '600519', name: '贵州茅台', triggers: ['SOS'], raw_triggers: ['sos'] }],
    }))

    const review = await readPatternReview('cn', bars)

    expect(review).toMatchObject({ asOf: '2026-12-16', through: '2026-12-18', sessions: 2, benchmark: '000300.SH' })
    expect(review?.rows[0]).toMatchObject({ symbol: '600519', initial: 10, last: 12 })
  })

  it('caps through to latest stock bar when benchmark is ahead by one session', async () => {
    const bars = vi.fn(async (symbols: string[], _count: number, index?: boolean) => {
      if (index) {
        return {
          '000300.SH': [
            { date: '2026-12-23', open: 1, high: 1, low: 1, close: 1, volume: 1 },
            { date: '2026-12-29', open: 1, high: 1, low: 1, close: 1, volume: 1 },
            { date: '2026-12-30', open: 1, high: 1, low: 1, close: 1, volume: 1 },
          ],
        }
      }
      return Object.fromEntries(symbols.map(symbol => [symbol, [
        { date: '2026-12-23', open: 10, high: 10, low: 10, close: 10, volume: 1 },
        { date: '2026-12-29', open: 12, high: 12, low: 12, close: 12, volume: 1 },
      ]]))
    }) as unknown as DailyMarketReader
    readReport.mockResolvedValueOnce(cnReport({
      fetch_stats: { as_of: '2026-12-23', source: 'postgresql', missing_quotes: 0 },
      metrics: { layer1: 1, layer2: 1, layer3: 1, total_hits: 1, benchmark_symbol: '000300.SH', sector_coverage: 0 },
      top_candidates: [{ symbol: '603171', name: '税友股份', triggers: ['SOS'], raw_triggers: ['sos'] }],
    }))

    const review = await readPatternReview('cn', bars)

    expect(review).toMatchObject({ asOf: '2026-12-23', through: '2026-12-29', sessions: 1, benchmark: '000300.SH' })
    expect(review?.rows[0]).toMatchObject({ symbol: '603171', initial: 10, last: 12 })
  })
})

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
