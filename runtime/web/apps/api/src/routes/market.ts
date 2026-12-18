import { Hono } from 'hono'
import { z } from 'zod'
import type { Env } from '../app'
import { authMiddleware, type AuthContext } from '../middleware/auth'
import { marketKey } from '../services/market-reader'

const query = z.object({
  symbol: z.string().trim().min(1).max(32),
  count: z.coerce.number().int().min(1).max(730).default(320),
})

export const marketRoutes = new Hono<{ Bindings: Env; Variables: { auth: AuthContext } }>()
marketRoutes.use('*', authMiddleware)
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
  if (!rows?.length) return c.json({ error: '库内缺少有效前复权日线' }, 404)
  return c.json({ source: 'postgresql', data: rows }, 200, { 'Cache-Control': 'private, no-store' })
})
