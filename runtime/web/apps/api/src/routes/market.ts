import { readFile, readdir } from 'node:fs/promises'
import { Hono } from 'hono'
import { z } from 'zod'
import { benchmarks, usReview, usScreen, type DailyMarketReader } from '@wyckoff/shared'
import type { Env } from '../app'
import { authMiddleware, createUserSupabase, type AuthContext } from '../middleware/auth'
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

async function screen(date?: string) {
  const file = date ? `us-${date}.json` : 'us_result.json'
  const report = usScreen.parse(JSON.parse(await readFile(`${directory}/${file}`, 'utf8')))
  if (date && date !== report.fetch_stats.as_of) throw new Error('Report date mismatch')
  return report
}

async function review(report: z.infer<typeof usScreen>, dates: string[], market: DailyMarketReader) {
  const asOf = report.fetch_stats.as_of
  const benchmark = report.metrics.benchmark_symbol
  const candidates = report.top_candidates
  const symbols = candidates.map(row => row.symbol)
  const [calendar, prices] = await Promise.all([market([benchmark], 90, true), market(symbols, 90)])
  // Match exact benchmark sessions. A suspended stock's next available bar is not its T+5 price.
  const bars = calendar[benchmark] ?? []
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

marketRoutes.get('/review', async (c) => {
  const date = z.string().date().optional().safeParse(c.req.query('date'))
  if (!date.success) return c.json({ error: '无效筛选日期' }, 400)
  if (!c.env.MARKET) return c.json({ error: '行情库未配置' }, 503)
  try {
    const latest = await screen()
    const asOf = latest.fetch_stats.as_of
    const archives = (await readdir(directory)).filter(s => /^us-\d{4}-\d{2}-\d{2}\.json$/.test(s))
      .map(s => s.slice(3, 13)).filter(d => d < asOf).sort().reverse().slice(0, 29)
    if (date.data && date.data !== asOf && !archives.includes(date.data)) return c.json({ error: '没有该日筛选' }, 404)
    const report = date.data && date.data !== asOf ? await screen(date.data) : latest
    return c.json(await review(report, [asOf, ...archives], c.env.MARKET), 200, privateHeaders)
  } catch {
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
    return c.json(await screen(), 200, privateHeaders)
  } catch {
    return c.json({ error: '暂时没有可用的美股收盘筛选报告' }, 503)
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
