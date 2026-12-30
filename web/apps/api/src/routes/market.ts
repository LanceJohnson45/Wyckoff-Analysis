import { readFile, readdir } from 'node:fs/promises'
import { Hono } from 'hono'
import { z } from 'zod'
import { benchmarks, screenReport, screenReportDetail, usReview, type DailyMarketReader, type ScreenReportPayload } from '@wyckoff/shared'
import type { Env } from '../app'
import { authMiddleware, createUserSupabase, type AuthContext } from '../middleware/auth'
import { getEventRiskReport } from '../services/event-risk'
import { getOrFetchFundamentals } from '../services/fundamentals'
import { marketKey } from '../services/market-reader'

const query = z.object({
  symbol: z.string().trim().min(1).max(32),
  count: z.coerce.number().int().min(1).max(730).default(320),
})

export const marketRoutes = new Hono<{ Bindings: Env; Variables: { auth: AuthContext } }>()
marketRoutes.use('*', authMiddleware)
const directory = '/var/lib/wyckoff-screen'
const privateHeaders = { 'Cache-Control': 'private, no-store' }
const screenMarketQuery = z.enum(['us', 'cn']).default('us')

async function screen(market: 'us' | 'cn', date?: string, reader?: DailyMarketReader) {
  const file = date ? `${market}-${date}.json` : `${market}_result.json`
  const report = screenReport.parse(JSON.parse(await readFile(`${directory}/${file}`, 'utf8')))
  if (report.market !== market) throw new Error('Report market mismatch')
  if (date && date !== report.fetch_stats.as_of) throw new Error('Report date mismatch')
  if (reader?.tags) {
    const syms = [
      ...report.top_candidates.map((c) => c.symbol),
      ...(report.top_trend_watch ?? []).slice(0, 20).map((t) => t.code),
    ]
    const tagMap = await reader.tags(market, syms).catch(() => ({} as Record<string, import('@wyckoff/shared').StockTagProfile>))
    report.top_candidates = report.top_candidates.map((c) => ({ ...c, tags: tagMap[c.symbol] }))
    report.top_trend_watch = (report.top_trend_watch ?? []).slice(0, 20).map((t) => ({ ...t, tags: tagMap[t.code] }))
  }
  return report
}

/** 把本地收盘筛选报告交给读盘室工具；读不到就返回 null，由调用方决定怎么提示。 */
export async function readScreenReport(market: 'us' | 'cn'): Promise<ScreenReportPayload | null> {
  try {
    const raw = JSON.parse(await readFile(`${directory}/${market}_result.json`, 'utf8'))
    const report = screenReportDetail.parse(raw)
    return report.market === market ? report : null
  } catch {
    return null
  }
}

async function review(report: z.infer<typeof screenReport>, dates: string[], market: DailyMarketReader) {
  const asOf = report.fetch_stats.as_of
  const benchmark = report.metrics.benchmark_symbol
  const candidates = report.top_candidates
  const symbols = candidates.map(row => row.symbol)
  const [calendar, prices] = await Promise.all([market([benchmark], 90, true), market(symbols, 90)])
  // Match exact benchmark sessions, capped to the latest available stock bar date so a benchmark
  // updated ahead of individual stocks never blanks out T+N returns for recent pools.
  const maxStockDate = Object.values(prices).reduce<string | null>((best, list) => {
    const d = list[list.length - 1]?.date ?? null
    return d && (!best || d > best) ? d : best
  }, null)
  const rawBars = calendar[benchmark] ?? []
  const bars = maxStockDate ? rawBars.filter(bar => bar.date <= maxStockDate) : rawBars
  const start = bars.findIndex(bar => bar.date === asOf)
  const sessions = start < 0 ? null : Math.min(5, bars.length - start - 1)
  const through = sessions === null ? null : bars[start + sessions]!.date
  const rows = candidates.map(row => {
    const history = prices[row.symbol] ?? []
    const initial = history.find(bar => bar.date === asOf)?.close ?? null
    const last = history.find(bar => bar.date === through)?.close ?? null
    return { ...row, initial, last }
  })
  return usReview.parse({ dates, asOf, through, sessions, benchmark, rows })
}

/** 复盘读数的单一实现：路由和读盘室工具都走这里，避免两套 T+N 口径。 */
export async function buildReview(
  market: 'us' | 'cn',
  bars: DailyMarketReader,
  date?: string,
): Promise<z.infer<typeof usReview>> {
  const latest = await screen(market, undefined, bars)
  const asOf = latest.fetch_stats.as_of
  const archives = (await readdir(directory))
    .filter(s => s.startsWith(`${market}-`) && /^[a-z]{2}-\d{4}-\d{2}-\d{2}\.json$/.test(s))
    .map(s => s.slice(3, 13)).filter(d => d < asOf).sort().reverse().slice(0, 29)
  if (date && date !== asOf && !archives.includes(date)) throw new Error('NO_SUCH_DATE')
  const report = date && date !== asOf ? await screen(market, date, bars) : latest
  return review(report, [asOf, ...archives], bars)
}

/** 把复盘读数交给读盘室工具；读不到返回 null。 */
export async function readPatternReview(
  market: 'us' | 'cn',
  bars: DailyMarketReader,
): Promise<z.infer<typeof usReview> | null> {
  try {
    return await buildReview(market, bars)
  } catch {
    return null
  }
}

marketRoutes.get('/review', async (c) => {
  const date = z.string().date().optional().safeParse(c.req.query('date'))
  if (!date.success) return c.json({ error: '无效筛选日期' }, 400)
  const market = screenMarketQuery.safeParse(c.req.query('market') ?? 'us')
  if (!market.success) return c.json({ error: '无效市场' }, 400)
  if (!c.env.MARKET) return c.json({ error: '行情库未配置' }, 503)
  try {
    const result = await buildReview(market.data, c.env.MARKET, date.data || undefined)
    return c.json(result, 200, privateHeaders)
  } catch (error) {
    if (error instanceof Error && error.message === 'NO_SUCH_DATE') return c.json({ error: '没有该日筛选' }, 404)
    return c.json({ error: '无法读取筛选或日线' }, 503)
  }
})

marketRoutes.get('/benchmarks', async (c) => {
  if (!c.env.MARKET) return c.json({ error: '行情库未配置' }, 503)
  const bars = await c.env.MARKET(['SPY.US', 'QQQ.US', 'IWM.US'], 2, true)
  return c.json(benchmarks.parse(bars), 200, privateHeaders)
})

marketRoutes.get('/us-screen', async (c) => {
  try {
    return c.json(await screen('us', undefined, c.env.MARKET), 200, privateHeaders)
  } catch {
    return c.json({ error: '暂时没有可用的美股收盘筛选报告' }, 503)
  }
})

marketRoutes.get('/cn-screen', async (c) => {
  try {
    return c.json(await screen('cn', undefined, c.env.MARKET), 200, privateHeaders)
  } catch {
    return c.json({ error: '暂时没有可用的 A 股收盘筛选报告' }, 503)
  }
})

marketRoutes.get('/daily', async (c) => {
  const parsed = query.safeParse(c.req.query())
  if (!parsed.success) return c.json({ error: '日线参数无效' }, 400)
  const { symbol, count } = parsed.data
  try {
    marketKey(symbol)
  } catch {
    return c.json({ error: '行情代码无效' }, 400)
  }
  if (!c.env.MARKET) return c.json({ error: '行情库未配置' }, 503)
  const rows = (await c.env.MARKET([symbol], count))[symbol]
  if (!rows?.length) return c.json({ error: '库内缺少有效日线' }, 404)
  return c.json({ source: 'postgresql', data: rows }, 200, { 'Cache-Control': 'private, no-store' })
})

marketRoutes.get('/fundamentals', async (c) => {
  const symbol = String(c.req.query('symbol') || '').trim()
  if (!symbol || symbol.length > 32) return c.json({ error: '代码参数无效' }, 400)
  const { accessToken } = c.get('auth')
  const supabase = createUserSupabase(c.env, accessToken)
  const snapshot = await getOrFetchFundamentals(supabase, symbol)
  return c.json(snapshot, 200, privateHeaders)
})

marketRoutes.get('/event-risk', async (c) => {
  const symbol = String(c.req.query('symbol') || '').trim()
  if (!symbol || symbol.length > 32) return c.json({ error: '代码参数无效' }, 400)
  const report = await getEventRiskReport(symbol)
  return c.json(report, 200, privateHeaders)
})
