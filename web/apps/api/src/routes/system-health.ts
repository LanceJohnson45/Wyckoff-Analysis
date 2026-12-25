import { Hono } from 'hono'
import type { Env } from '../app'
import { authMiddleware } from '../middleware/auth'

export const systemHealthRoutes = new Hono<{ Bindings: Env }>()
systemHealthRoutes.use('*', authMiddleware)

systemHealthRoutes.get('/', async (c) => {
  const market = c.env.MARKET
  const readScreen = c.env.SCREEN_REPORT
  const [bars, cnScreen, usScreen] = await Promise.all([
    market
      ? market(['000300.SH', '000001.SH', '600519.SH', 'SPY.US'], 1, true).catch(() => ({} as Record<string, Array<{ date?: string }>>))
      : Promise.resolve({} as Record<string, Array<{ date?: string }>>),
    readScreen ? readScreen('cn').catch(() => null) : Promise.resolve(null),
    readScreen ? readScreen('us').catch(() => null) : Promise.resolve(null),
  ])
  const cnIndexDate = bars['000300.SH']?.[0]?.date ?? null
  const cnBarsDate = bars['600519.SH']?.[0]?.date ?? null
  const cnScreenDate = cnScreen?.fetch_stats?.as_of ?? null
  const cnHits = Array.isArray(cnScreen?.top_candidates) ? cnScreen.top_candidates.length : 0

  const usBarsDate = bars['SPY.US']?.[0]?.date ?? null
  const usScreenDate = usScreen?.fetch_stats?.as_of ?? null
  const usHits = Array.isArray(usScreen?.top_candidates) ? usScreen.top_candidates.length : 0

  const cnOk = Boolean(cnBarsDate && cnIndexDate && cnScreenDate && cnIndexDate >= cnBarsDate && cnScreenDate >= cnBarsDate)
  const usOk = Boolean(usBarsDate && usScreenDate && usScreenDate >= usBarsDate)

  return c.json({
    cn: {
      barsDate: cnBarsDate,
      indexDate: cnIndexDate,
      screenDate: cnScreenDate,
      hits: cnHits,
      ok: cnOk,
      issue: !cnOk
        ? (!cnIndexDate || (cnBarsDate && cnIndexDate < cnBarsDate)
            ? `A股指数落后（${cnIndexDate || '缺失'} < 行情 ${cnBarsDate || '-'}）`
            : `A股筛选滞后（${cnScreenDate || '缺失'} < 行情 ${cnBarsDate || '-'}）`)
        : null,
    },
    us: {
      barsDate: usBarsDate,
      screenDate: usScreenDate,
      hits: usHits,
      ok: usOk,
      issue: !usOk ? `美股筛选滞后（${usScreenDate || '缺失'} < 行情 ${usBarsDate || '-'}）` : null,
    },
    checkedAt: new Date().toISOString(),
  })
})
