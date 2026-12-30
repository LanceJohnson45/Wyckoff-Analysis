import { Hono } from 'hono'
import type { Env } from '../app'
import { authMiddleware } from '../middleware/auth'
import { fetchBroadEtfFlow, fetchCnAnomalyMonitor, fetchCnThemeRotation, fetchCnWaterLevel } from '../services/cn-market-intel'
import { fetchCnValueScreen } from '../services/cn-value-screen'
import { fetchEastmoneyLiveZtPool } from '../services/eastmoney-zt'
import {
  fetchKplDepthInsight,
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

kplRoutes.get('/live-zt-pool', async (c) => {
  const refresh = c.req.query('refresh') === '1'
  try {
    return c.json(await fetchEastmoneyLiveZtPool(validDate(c.req.query('date')), refresh), 200)
  } catch {
    return c.json({ error: '实时涨停池获取失败' }, 502)
  }
})

kplRoutes.get('/water-level', async (c) => {
  const dsn = c.env.WYCKOFF_MARKET_DSN?.trim()
  if (!dsn) return c.json({ error: '行情库未配置' }, 503)
  const refresh = c.req.query('refresh') === '1'
  try {
    const data = await fetchCnWaterLevel(dsn, refresh)
    if (!data) return c.json({ error: '全市场水位数据不足' }, 404)
    return c.json(data, 200)
  } catch {
    return c.json({ error: '全市场水位计算失败' }, 502)
  }
})

kplRoutes.get('/anomaly-monitor', async (c) => {
  const dsn = c.env.WYCKOFF_MARKET_DSN?.trim()
  if (!dsn) return c.json({ error: '行情库未配置' }, 503)
  const refresh = c.req.query('refresh') === '1'
  try {
    return c.json(await fetchCnAnomalyMonitor(dsn, refresh), 200)
  } catch {
    return c.json({ error: '异动监管监测获取失败' }, 502)
  }
})

kplRoutes.get('/theme-rotation', async (c) => {
  const refresh = c.req.query('refresh') === '1'
  try {
    return c.json(await fetchCnThemeRotation(refresh), 200)
  } catch {
    return c.json({ error: '主线轮动数据获取失败' }, 502)
  }
})

kplRoutes.get('/broad-etf-flow', async (c) => {
  const dsn = c.env.WYCKOFF_MARKET_DSN?.trim()
  if (!dsn) return c.json({ error: '行情库未配置' }, 503)
  const refresh = c.req.query('refresh') === '1'
  try {
    return c.json(await fetchBroadEtfFlow(dsn, refresh), 200)
  } catch {
    return c.json({ error: '宽基ETF动向获取失败' }, 502)
  }
})

kplRoutes.get('/value-screen', async (c) => {
  const refresh = c.req.query('refresh') === '1'
  try {
    return c.json(await fetchCnValueScreen(refresh), 200)
  } catch {
    return c.json({ error: '基本面价值选股获取失败' }, 502)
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

kplRoutes.get('/longhubang', async (c) => {
  try {
    return c.json(await fetchKplLonghubang(validDate(c.req.query('date'))), 200)
  } catch {
    return c.json({ error: '龙虎榜获取失败' }, 502)
  }
})
