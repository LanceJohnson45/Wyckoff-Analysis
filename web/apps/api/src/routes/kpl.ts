import { Hono } from 'hono'
import type { Env } from '../app'
import { authMiddleware } from '../middleware/auth'
import {
  fetchKplDepthInsight,
  fetchKplFullLadder,
  fetchKplIndexIntraday,
  fetchKplLonghubang,
  fetchKplMood,
  fetchKplNewHighSeries,
  fetchKplSectorIntraday,
  fetchKplSectors,
  fetchKplStockIntraday,
  fetchKplWithdrawals,
  isCnTradingHours,
} from '../services/kaipanla'

export const kplRoutes = new Hono<{ Bindings: Env }>()
kplRoutes.use('*', authMiddleware)

function validDate(raw: string | undefined): string | undefined {
  const s = String(raw || '').trim()
  return /^\d{4}-\d{2}-\d{2}$/.test(s) ? s : undefined
}

kplRoutes.get('/status', (c) => c.json({ tradingOpen: isCnTradingHours(), now: new Date().toISOString() }))

kplRoutes.get('/mood', async (c) => {
  try {
    return c.json(await fetchKplMood(), 200)
  } catch {
    return c.json({ error: '市场情绪获取失败' }, 502)
  }
})

kplRoutes.get('/withdrawals', async (c) => {
  try {
    return c.json(await fetchKplWithdrawals(), 200)
  } catch {
    return c.json({ error: '大幅回撤榜获取失败' }, 502)
  }
})

kplRoutes.get('/sectors', async (c) => {
  try {
    return c.json(await fetchKplSectors(validDate(c.req.query('date'))), 200)
  } catch {
    return c.json({ error: '涨停板块排行获取失败' }, 502)
  }
})

kplRoutes.get('/sector-intraday', async (c) => {
  const code = String(c.req.query('code') || '').trim()
  if (!/^[0-9A-Za-z]{4,12}$/.test(code)) return c.json({ error: '板块代码无效' }, 400)
  const refresh = c.req.query('refresh') === '1'
  try {
    return c.json(await fetchKplSectorIntraday(code, validDate(c.req.query('date')), refresh), 200)
  } catch {
    return c.json({ error: '板块分时获取失败' }, 502)
  }
})

kplRoutes.get('/stock-intraday', async (c) => {
  const code = String(c.req.query('code') || '').trim()
  if (!/^\d{6}(\.(SH|SZ|BJ))?$/i.test(code)) return c.json({ error: '仅支持 6 位 A 股代码' }, 400)
  try {
    return c.json(await fetchKplStockIntraday(code, validDate(c.req.query('date'))), 200)
  } catch {
    return c.json({ error: '个股分时获取失败' }, 502)
  }
})

kplRoutes.get('/index-intraday', async (c) => {
  const code = String(c.req.query('code') || 'SH000001').trim().toUpperCase()
  if (!/^(SH|SZ)\d{6}$/.test(code)) return c.json({ error: '指数代码无效' }, 400)
  try {
    return c.json(await fetchKplIndexIntraday(code, validDate(c.req.query('date'))), 200)
  } catch {
    return c.json({ error: '指数分时获取失败' }, 502)
  }
})

kplRoutes.get('/depth-insight', async (c) => {
  const refresh = c.req.query('refresh') === '1'
  try {
    return c.json(await fetchKplDepthInsight(validDate(c.req.query('date')), refresh), 200)
  } catch {
    return c.json({ error: '深度透视数据获取失败' }, 502)
  }
})

kplRoutes.get('/new-high', async (c) => {
  const days = Number(c.req.query('days') || '60')
  const refresh = c.req.query('refresh') === '1'
  try {
    return c.json(await fetchKplNewHighSeries(Number.isFinite(days) ? days : 60, refresh), 200)
  } catch {
    return c.json({ error: '百日新高数据获取失败' }, 502)
  }
})

kplRoutes.get('/ladder', async (c) => {
  const refresh = c.req.query('refresh') === '1'
  try {
    return c.json(await fetchKplFullLadder(validDate(c.req.query('date')), refresh), 200)
  } catch {
    return c.json({ error: '连板梯队获取失败' }, 502)
  }
})

kplRoutes.get('/longhubang', async (c) => {
  try {
    return c.json(await fetchKplLonghubang(validDate(c.req.query('date'))), 200)
  } catch {
    return c.json({ error: '龙虎榜获取失败' }, 502)
  }
})
