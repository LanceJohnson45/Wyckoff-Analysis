/**
 * A 股市场真实水位（平均股价通道 + MA20/MA60 占比）与交易所异动/严重异动剩余空间监测。
 * 全部基于本地只读 PostgreSQL 日线 + 东财实时涨停池计算，零付费依赖。
 */

import postgres from 'postgres'
import { fetchEastmoneyLiveZtPool } from './eastmoney-zt'
import { isCnTradingHours } from './kaipanla'

export interface CnWaterLevelData {
  date: string
  sampleSize: number
  avgPrice: number
  min250: number
  max250: number
  channelPosPct: number
  percentile250: number
  aboveMa20Pct: number
  aboveMa60Pct: number
  series: Array<{ date: string; avgPrice: number }>
  fetchedAt: string
}

export type AnomalyLevel = 'severe_hit' | 'severe_warn' | 'normal_hit' | 'near_normal' | 'safe'

export interface CnAnomalyItem {
  code: string
  name: string
  boards: number
  boardText: string
  sector: string
  level: AnomalyLevel
  levelLabel: string
  dev3dPct: number
  dev10dPct: number
  dev30dPct: number
  roomNormalPct: number
  roomSeverePct: number
  severeWindow: '10d' | '30d'
}

export interface CnAnomalyMonitorData {
  date: string
  total: number
  counts: Record<AnomalyLevel, number>
  items: CnAnomalyItem[]
  fetchedAt: string
}

const sqlPool = new Map<string, ReturnType<typeof postgres>>()
let waterCache: { expires: number; value: CnWaterLevelData } | null = null
let anomalyCache: { expires: number; value: CnAnomalyMonitorData } | null = null

function getSql(dsn: string) {
  let s = sqlPool.get(dsn)
  if (!s) {
    s = postgres(dsn, {
      max: 2,
      connect_timeout: 6,
      idle_timeout: 20,
      connection: { default_transaction_read_only: true, statement_timeout: 15000 },
      onnotice: () => {},
    })
    sqlPool.set(dsn, s)
  }
  return s
}

export async function fetchCnWaterLevel(dsn: string, forceRefresh = false): Promise<CnWaterLevelData | null> {
  if (!forceRefresh && waterCache && waterCache.expires > Date.now()) return waterCache.value
  const sql = getSql(dsn)
  const [anchor] = await sql<{ date: string }[]>`
    SELECT to_char(date, 'YYYY-MM-DD') AS date
    FROM public.stock_hist_cache
    WHERE adjust = 'qfq' AND symbol ~ '^(00|30|60|68)[0-9]{4}$' AND date <= current_date
    GROUP BY date HAVING count(*) >= 1000
    ORDER BY date DESC LIMIT 1`
  if (!anchor?.date) return null

  const [seriesRows, [maRow]] = await Promise.all([
    sql<{ date: string; avg_price: number; cnt: number }[]>`
      SELECT to_char(date, 'YYYY-MM-DD') AS date, avg(close)::float AS avg_price, count(*)::int AS cnt
      FROM public.stock_hist_cache
      WHERE adjust = 'qfq' AND symbol ~ '^(00|30|60|68)[0-9]{4}$'
        AND date >= (${anchor.date}::date - interval '380 days') AND date <= ${anchor.date}::date
        AND close > 0 AND close < 5000
      GROUP BY date HAVING count(*) >= 3500
      ORDER BY date ASC`,
    sql<{ total: number; above20: number; above60: number }[]>`
      WITH w AS (
        SELECT symbol, date, close,
               avg(close) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN 19 PRECEDING AND CURRENT ROW) AS ma20,
               avg(close) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN 59 PRECEDING AND CURRENT ROW) AS ma60,
               count(*) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN 59 PRECEDING AND CURRENT ROW) AS cnt60
        FROM public.stock_hist_cache
        WHERE adjust = 'qfq' AND symbol ~ '^(00|30|60|68)[0-9]{4}$'
          AND date >= (${anchor.date}::date - interval '105 days') AND date <= ${anchor.date}::date
          AND close > 0
      )
      SELECT count(*)::int AS total,
             count(*) FILTER (WHERE close >= ma20)::int AS above20,
             count(*) FILTER (WHERE cnt60 >= 50 AND close >= ma60)::int AS above60
      FROM w WHERE date = ${anchor.date}::date`,
  ])
  if (!seriesRows.length || !maRow || maRow.total < 1000) return null
  const prices = seriesRows.map((r) => r.avg_price)
  const cur = prices[prices.length - 1]!
  const min250 = Math.min(...prices)
  const max250 = Math.max(...prices)
  const span = Math.max(max250 - min250, 1e-6)
  const belowCount = prices.filter((p) => p <= cur).length
  const value: CnWaterLevelData = {
    date: anchor.date,
    sampleSize: maRow.total,
    avgPrice: Number(cur.toFixed(2)),
    min250: Number(min250.toFixed(2)),
    max250: Number(max250.toFixed(2)),
    channelPosPct: Number((((cur - min250) / span) * 100).toFixed(1)),
    percentile250: Number(((belowCount / prices.length) * 100).toFixed(1)),
    aboveMa20Pct: Number(((maRow.above20 / maRow.total) * 100).toFixed(1)),
    aboveMa60Pct: Number(((maRow.above60 / maRow.total) * 100).toFixed(1)),
    series: seriesRows.slice(-60).map((r) => ({ date: r.date, avgPrice: Number(r.avg_price.toFixed(2)) })),
    fetchedAt: new Date().toISOString(),
  }
  waterCache = { expires: Date.now() + 10 * 60_000, value }
  return value
}

function calcWindowDev(closes: number[], benchCloses: number[], window: number): { ret: number; dev: number } {
  const n = closes.length
  const bn = benchCloses.length
  if (n < 2 || bn < 2) return { ret: 0, dev: 0 }
  const idx = Math.max(0, n - 1 - window)
  const bIdx = Math.max(0, bn - 1 - window)
  const ret = closes[idx]! > 0 ? closes[n - 1]! / closes[idx]! - 1 : 0
  const bRet = benchCloses[bIdx]! > 0 ? benchCloses[bn - 1]! / benchCloses[bIdx]! - 1 : 0
  return { ret, dev: ret - bRet }
}

function classifyAnomaly(
  code: string,
  closes: number[],
  benchCloses: number[],
): Omit<CnAnomalyItem, 'code' | 'name' | 'boards' | 'boardText' | 'sector'> {
  const is20cm = code.startsWith('30') || code.startsWith('68')
  const normalThresh = is20cm ? 0.30 : 0.20
  const w3 = calcWindowDev(closes, benchCloses, 3)
  const w10 = calcWindowDev(closes, benchCloses, 10)
  const w30 = calcWindowDev(closes, benchCloses, 30)
  // 公式：(阈值 - 当前偏离) / (1 + 同期收益)，与交易所偏离度计算口径一致
  const roomNormal = ((normalThresh - w3.dev) / Math.max(1 + w3.ret, 0.1)) * 100
  const room10 = ((1.0 - w10.dev) / Math.max(1 + w10.ret, 0.1)) * 100
  const room30 = ((2.0 - w30.dev) / Math.max(1 + w30.ret, 0.1)) * 100
  const severeWindow: '10d' | '30d' = room10 <= room30 ? '10d' : '30d'
  const roomSevere = Math.min(room10, room30)

  let level: AnomalyLevel = 'safe'
  let levelLabel = '未触发'
  if (w10.dev >= 1.0 || w30.dev >= 2.0) {
    level = 'severe_hit'
    levelLabel = '已触严重'
  } else if (roomSevere <= 15) {
    level = 'severe_warn'
    levelLabel = '严重预警'
  } else if (Math.abs(w3.dev) >= normalThresh) {
    level = 'normal_hit'
    levelLabel = '已触普通'
  } else if (roomNormal <= 10) {
    level = 'near_normal'
    levelLabel = '临界'
  }
  return {
    level,
    levelLabel,
    dev3dPct: Number((w3.dev * 100).toFixed(1)),
    dev10dPct: Number((w10.dev * 100).toFixed(1)),
    dev30dPct: Number((w30.dev * 100).toFixed(1)),
    roomNormalPct: Number(roomNormal.toFixed(1)),
    roomSeverePct: Number(roomSevere.toFixed(1)),
    severeWindow,
  }
}

const LEVEL_RANK: Record<AnomalyLevel, number> = {
  severe_hit: 0,
  severe_warn: 1,
  normal_hit: 2,
  near_normal: 3,
  safe: 4,
}

export async function fetchCnAnomalyMonitor(dsn: string, forceRefresh = false): Promise<CnAnomalyMonitorData> {
  if (!forceRefresh && anomalyCache && anomalyCache.expires > Date.now()) return anomalyCache.value
  const pool = await fetchEastmoneyLiveZtPool(undefined, forceRefresh)
  const targets = pool.stocks.slice(0, 35)
  const counts: Record<AnomalyLevel, number> = { severe_hit: 0, severe_warn: 0, normal_hit: 0, near_normal: 0, safe: 0 }
  if (!targets.length) {
    return { date: pool.date, total: 0, counts, items: [], fetchedAt: new Date().toISOString() }
  }
  const sql = getSql(dsn)
  const syms = [...new Set([...targets.map((t) => t.code), 'INDEX:CN:000001', 'INDEX:CN:399001'])]
  const rows = await sql<{ symbol: string; date: string; close: number }[]>`
    SELECT u.symbol, to_char(b.date, 'YYYY-MM-DD') AS date, b.close::float AS close
    FROM unnest(string_to_array(${syms.join(',')}::text, ',')) AS u(symbol)
    CROSS JOIN LATERAL (
      SELECT date, close FROM public.stock_hist_cache
      WHERE symbol = u.symbol AND adjust = 'qfq' AND date <= current_date AND close > 0
      ORDER BY date DESC LIMIT 35
    ) b ORDER BY u.symbol, b.date ASC`
  const bySym = new Map<string, Array<{ date: string; close: number }>>()
  for (const r of rows) {
    const arr = bySym.get(r.symbol) ?? []
    arr.push({ date: r.date, close: r.close })
    bySym.set(r.symbol, arr)
  }
  const items: CnAnomalyItem[] = targets.map((t) => {
    const hist = [...(bySym.get(t.code) ?? [])]
    if (t.price > 0 && (!hist.length || hist[hist.length - 1]!.date < pool.date)) {
      hist.push({ date: pool.date, close: t.price })
    }
    const benchKey = t.code.startsWith('6') ? 'INDEX:CN:000001' : 'INDEX:CN:399001'
    const benchHist = bySym.get(benchKey) ?? []
    const calc = classifyAnomaly(t.code, hist.map((x) => x.close), benchHist.map((x) => x.close))
    counts[calc.level] += 1
    return { code: t.code, name: t.name, boards: t.boards, boardText: t.boardText, sector: t.sector, ...calc }
  })
  items.sort((a, b) => LEVEL_RANK[a.level] - LEVEL_RANK[b.level] || a.roomSeverePct - b.roomSeverePct)
  const value: CnAnomalyMonitorData = {
    date: pool.date,
    total: items.length,
    counts,
    items,
    fetchedAt: new Date().toISOString(),
  }
  anomalyCache = { expires: Date.now() + (isCnTradingHours() ? 30_000 : 5 * 60_000), value }
  return value
}

export type ThemeLifecycle = 'launch' | 'expand' | 'hold' | 'fade'

export interface ThemeRotationItem {
  sector: string
  prevCount: number
  currCount: number
  delta: number
  status: ThemeLifecycle
  statusLabel: string
  topBoard: number
  totalSealAmount: number
  leaders: Array<{ code: string; name: string; boardText: string; firstSealTime: string }>
}

export interface CnThemeRotationData {
  prevDate: string
  currDate: string
  heating: ThemeRotationItem[]
  cooling: ThemeRotationItem[]
  fetchedAt: string
}

let rotationCache: { expires: number; value: CnThemeRotationData } | null = null

function shiftIso(iso: string, days: number): string {
  const [y, m, d] = iso.split('-').map(Number)
  return new Date(Date.UTC(y, m - 1, d + days)).toISOString().slice(0, 10)
}

export async function fetchCnThemeRotation(forceRefresh = false): Promise<CnThemeRotationData> {
  if (!forceRefresh && rotationCache && rotationCache.expires > Date.now()) return rotationCache.value
  const curr = await fetchEastmoneyLiveZtPool(undefined, forceRefresh)
  let prev = { date: '', groups: [] as typeof curr.groups }
  for (let step = 1; step <= 7; step++) {
    const cand = await fetchEastmoneyLiveZtPool(shiftIso(curr.date, -step), false).catch(() => null)
    if (cand && cand.total > 0 && cand.date !== curr.date) {
      prev = cand
      break
    }
  }
  const prevMap = new Map(prev.groups.map((g) => [g.sector, g]))
  const currMap = new Map(curr.groups.map((g) => [g.sector, g]))
  const allSectors = new Set([...prevMap.keys(), ...currMap.keys()])
  const items: ThemeRotationItem[] = []
  for (const sector of allSectors) {
    const p = prevMap.get(sector)
    const c = currMap.get(sector)
    const prevCount = p?.count ?? 0
    const currCount = c?.count ?? 0
    const delta = currCount - prevCount
    let status: ThemeLifecycle = 'hold'
    let statusLabel = '延续'
    if (prevCount === 0 && currCount >= 2) {
      status = 'launch'
      statusLabel = '启动'
    } else if (delta > 0) {
      status = 'expand'
      statusLabel = '扩散'
    } else if (delta < 0) {
      status = 'fade'
      statusLabel = '退潮'
    }
    const stocks = c?.stocks ?? []
    items.push({
      sector,
      prevCount,
      currCount,
      delta,
      status,
      statusLabel,
      topBoard: stocks.reduce((m, s) => Math.max(m, s.boards), 0),
      totalSealAmount: c?.totalSealAmount ?? 0,
      leaders: stocks.slice(0, 3).map((s) => ({
        code: s.code,
        name: s.name,
        boardText: s.boardText,
        firstSealTime: s.firstSealTime,
      })),
    })
  }
  const heating = items
    .filter((x) => x.delta > 0 && x.currCount >= 2)
    .sort((a, b) => b.delta - a.delta || b.currCount - a.currCount)
    .slice(0, 8)
  const cooling = items
    .filter((x) => x.delta < 0 && x.prevCount >= 2)
    .sort((a, b) => a.delta - b.delta || b.prevCount - a.prevCount)
    .slice(0, 8)
  const value: CnThemeRotationData = {
    prevDate: prev.date || '-',
    currDate: curr.date,
    heating,
    cooling,
    fetchedAt: new Date().toISOString(),
  }
  rotationCache = { expires: Date.now() + (isCnTradingHours() ? 60_000 : 10 * 60_000), value }
  return value
}

export interface BroadEtfItem {
  code: string
  name: string
  date: string
  close: number
  pctChg: number
  ret5dPct: number
  amountYi: number
  volRatio20d: number
  aboveMa20: boolean
  bias20Pct: number
}

export interface BroadEtfFlowData {
  date: string
  items: BroadEtfItem[]
  fetchedAt: string
}

const CORE_BROAD_ETFS: Array<{ code: string; name: string }> = [
  { code: '510300', name: '沪深300ETF' },
  { code: '510500', name: '中证500ETF' },
  { code: '159915', name: '创业板ETF' },
  { code: '588000', name: '科创50ETF' },
  { code: '510050', name: '上证50ETF' },
  { code: '159338', name: '中证A500ETF' },
]

let etfFlowCache: { expires: number; value: BroadEtfFlowData } | null = null

export async function fetchBroadEtfFlow(dsn: string, forceRefresh = false): Promise<BroadEtfFlowData> {
  if (!forceRefresh && etfFlowCache && etfFlowCache.expires > Date.now()) return etfFlowCache.value
  const sql = getSql(dsn)
  const codes = CORE_BROAD_ETFS.map((e) => e.code)
  type BroadRow = { symbol: string; date: string; close: number; amount: number; pct_chg: number | null }
  const rows = await sql<BroadRow[]>`
    SELECT u.symbol, to_char(b.date, 'YYYY-MM-DD') AS date, b.close::float AS close,
           COALESCE(b.amount, b.close * b.volume)::float AS amount, b.pct_chg::float AS pct_chg
    FROM unnest(string_to_array(${codes.join(',')}::text, ',')) AS u(symbol)
    CROSS JOIN LATERAL (
      SELECT date, close, amount, volume, pct_chg FROM public.stock_hist_cache
      WHERE symbol = u.symbol AND adjust = 'qfq' AND date <= current_date AND close > 0
      ORDER BY date DESC LIMIT 25
    ) b ORDER BY u.symbol, b.date ASC`
  const bySym = new Map<string, BroadRow[]>()
  for (const r of rows) {
    const arr = bySym.get(r.symbol) ?? []
    arr.push(r)
    bySym.set(r.symbol, arr)
  }
  const items: BroadEtfItem[] = []
  for (const meta of CORE_BROAD_ETFS) {
    const list = bySym.get(meta.code) ?? []
    if (list.length < 6) continue
    const last = list[list.length - 1]!
    const prev5 = list[Math.max(0, list.length - 6)]!
    const ma20Slice = list.slice(-20)
    const ma20 = ma20Slice.reduce((s, x) => s + x.close, 0) / ma20Slice.length
    const avgAmt20 = ma20Slice.reduce((s, x) => s + x.amount, 0) / ma20Slice.length
    items.push({
      code: meta.code,
      name: meta.name,
      date: last.date,
      close: Number(last.close.toFixed(3)),
      pctChg: Number((last.pct_chg ?? 0).toFixed(2)),
      ret5dPct: Number((((last.close / prev5.close) - 1) * 100).toFixed(2)),
      amountYi: Number((last.amount / 1e8).toFixed(2)),
      volRatio20d: Number((avgAmt20 > 0 ? last.amount / avgAmt20 : 1).toFixed(2)),
      aboveMa20: last.close >= ma20,
      bias20Pct: Number((((last.close / ma20) - 1) * 100).toFixed(2)),
    })
  }
  const value: BroadEtfFlowData = {
    date: items[0]?.date ?? '',
    items,
    fetchedAt: new Date().toISOString(),
  }
  etfFlowCache = { expires: Date.now() + 10 * 60_000, value }
  return value
}
