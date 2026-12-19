/**
 * 开盘啦（Longhuvip）A 股盘中行情与分时服务。
 *
 * 频控设计：
 * 1. 所有上游 HTTP 请求强制走单一 Promise 串行队列（serialQueue），任意两次请求间隔 ≥ 900ms；
 * 2. 每个接口独立内存缓存（15s~60s TTL），多用户/重复刷新直接命中缓存，绝不突发打挂上游。
 */

import { randomUUID } from 'node:crypto'

const HIST_URL = 'https://apphis.longhuvip.com/w1/api/index.php'
const LIVE_URL = 'https://apphwhq.longhuvip.com/w1/api/index.php'
const LHB_URL = 'https://applhb.longhuvip.com/w1/api/index.php'
const MIN_INTERVAL_MS = 900

let queueTail: Promise<void> = Promise.resolve()
let lastCallAt = 0
const cache = new Map<string, { expires: number; value: unknown }>()

function waitMs(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms))
}

async function serialPost(url: string, payload: Record<string, string>, host: string): Promise<Record<string, unknown>> {
  let result!: Record<string, unknown>
  let err: unknown
  const run = async () => {
    const gap = MIN_INTERVAL_MS - (Date.now() - lastCallAt)
    if (gap > 0) await waitMs(gap)
    lastCallAt = Date.now()
    const body = new URLSearchParams({
      PhoneOSNew: '1',
      DeviceID: randomUUID(),
      VerSion: '5.21.0.2',
      apiv: 'w42',
      ...payload,
    }).toString()
    const controller = new AbortController()
    const timer = setTimeout(() => controller.abort(), 8000)
    try {
      const resp = await fetch(`${url}?apiv=w42&PhoneOSNew=1&VerSion=5.21.0.2`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/x-www-form-urlencoded; charset=UTF-8',
          'User-Agent': 'Dalvik/2.1.0 (Linux; U; Android 9; SHARK PRS-A0 Build/PQ3A.190605.01141736)',
          Host: host,
        },
        body,
        signal: controller.signal,
      })
      if (!resp.ok) throw new Error(`kpl HTTP ${resp.status}`)
      result = (await resp.json()) as Record<string, unknown>
    } finally {
      clearTimeout(timer)
    }
  }
  const job = queueTail.then(run, run)
  queueTail = job.catch(() => {})
  try {
    await job
  } catch (e) {
    err = e
  }
  if (err) throw err
  return result
}

async function cachedCall<T>(key: string, ttlMs: number, loader: () => Promise<T>, bypass = false): Promise<T> {
  const hit = cache.get(key)
  if (!bypass && hit && hit.expires > Date.now()) return hit.value as T
  const value = await loader()
  cache.set(key, { expires: Date.now() + ttlMs, value })
  return value
}

export function isCnTradingHours(now = new Date()): boolean {
  const bj = new Date(now.getTime() + 8 * 3600 * 1000)
  const dow = bj.getUTCDay()
  if (dow === 0 || dow === 6) return false
  const mins = bj.getUTCHours() * 60 + bj.getUTCMinutes()
  return (mins >= 9 * 60 + 25 && mins <= 11 * 60 + 35) || (mins >= 13 * 60 && mins <= 15 * 60 + 5)
}

export interface KplMood {
  up: number
  down: number
  limitUp: number
  limitDown: number
  actualLimitUp: number
  actualLimitDown: number
  ratio: number
  volumeWan: number
  prevVolumeWan: number
  tradingOpen: boolean
  fetchedAt: string
}

export async function fetchKplMood(): Promise<KplMood> {
  return cachedCall('mood', 15_000, async () => {
    const moodRaw = await serialPost(LIVE_URL, { c: 'MarketMood', a: 'MoodNumCount' }, 'apphwhq.longhuvip.com')
    const list = (moodRaw.list && typeof moodRaw.list === 'object' ? moodRaw.list : {}) as Record<string, unknown>
    return {
      up: Number(list.SZJS ?? 0),
      down: Number(list.XDJS ?? 0),
      limitUp: Number(list.ZTJS ?? 0),
      limitDown: Number(list.DTJS ?? 0),
      actualLimitUp: Number(list.ZTJS ?? 0),
      actualLimitDown: Number(list.DTJS ?? 0),
      ratio: Number(list.bl ?? 0),
      volumeWan: Number(list.qscln ?? 0),
      prevVolumeWan: Number(list.q_zrcs ?? 0),
      tradingOpen: isCnTradingHours(),
      fetchedAt: new Date().toISOString(),
    }
  })
}

export interface KplWithdrawalItem {
  code: string
  name: string
  price: number
  changePct: number
  pullbackPct: number
}

export async function fetchKplWithdrawals(): Promise<{ date: string; items: KplWithdrawalItem[] }> {
  return cachedCall('withdrawals', 20_000, async () => {
    const raw = await serialPost(
      LIVE_URL,
      { c: 'HomeDingPan', a: 'SharpWithdrawalList', Order: '0', st: '20', Index: '0', Type: '5' },
      'apphwhq.longhuvip.com',
    )
    const rows = Array.isArray(raw.info) ? raw.info : Array.isArray(raw.list) ? raw.list : []
    const items: KplWithdrawalItem[] = rows
      .filter((r): r is unknown[] => Array.isArray(r) && r.length >= 7)
      .map((r) => ({
        code: String(r[0] ?? ''),
        name: String(r[1] ?? ''),
        price: Number(r[4] ?? 0),
        changePct: Number(r[5] ?? 0),
        pullbackPct: Number(r[6] ?? 0),
      }))
    return { date: String(raw.date ?? ''), items }
  })
}

export interface KplSectorItem {
  code: string
  name: string
  limitUpCount: number
  stocks: Array<{ code: string; name: string; boards: string; reason: string; sealAmount: number }>
}

export async function fetchKplSectors(day?: string): Promise<{ date: string; sectors: KplSectorItem[] }> {
  const key = `sectors:${day || 'latest'}`
  return cachedCall(key, 30_000, async () => {
    const payload: Record<string, string> = { c: 'DailyLimitResumption', a: 'GetPlateInfo_w38', st: '30', Index: '0' }
    if (day) payload.Day = day
    const raw = await serialPost(LIVE_URL, payload, 'apphwhq.longhuvip.com')
    const list = Array.isArray(raw.list) ? raw.list : []
    const sectors: KplSectorItem[] = list
      .filter((s): s is Record<string, unknown> => Boolean(s && typeof s === 'object'))
      .map((s) => {
        const sList = Array.isArray(s.StockList) ? s.StockList : []
        return {
          code: String(s.ZSCode ?? s.PlateID ?? s.code ?? ''),
          name: String(s.ZSName ?? s.PlateName ?? s.name ?? ''),
          limitUpCount: Number(s.num ?? 0),
          stocks: sList
            .filter((x): x is unknown[] => Array.isArray(x) && x.length >= 17)
            .slice(0, 6)
            .map((x) => ({
              code: String(x[0] ?? ''),
              name: String(x[1] ?? ''),
              boards: String(x[9] ?? ''),
              sealAmount: Number(x[12] ?? 0),
              reason: String(x[16] ?? ''),
            })),
        }
      })
      .filter((s) => s.code && s.name)
    return { date: String(raw.date ?? day ?? ''), sectors }
  })
}

export interface KplIntradayPoint {
  time: string
  price: number
  avgPrice: number
  volume: number
}

export interface KplIntradaySeries {
  code: string
  date: string
  preclose: number
  points: KplIntradayPoint[]
  tradingOpen: boolean
  fetchedAt?: string
  cached?: boolean
}

function parseTrendPoints(raw: Record<string, unknown>, isStock: boolean): KplIntradayPoint[] {
  const trend = Array.isArray(raw.trend) ? raw.trend : []
  let priceSum = 0
  let count = 0
  return trend
    .filter((r): r is unknown[] => Array.isArray(r) && r.length >= 2)
    .map((r) => {
      const price = Number(r[1] ?? 0)
      const validPrice = Number.isFinite(price) && price > 0 ? price : 0
      if (validPrice > 0) {
        priceSum += validPrice
        count += 1
      }
      const rawAvg = isStock ? Number(r[2] ?? 0) : 0
      const runningAvg = count > 0 ? priceSum / count : validPrice
      const avgPrice = Number.isFinite(rawAvg) && rawAvg > 0 ? rawAvg : runningAvg
      const volRaw = isStock ? Number(r[3] ?? 0) : Number(r[2] ?? 0)
      return {
        time: String(r[0] ?? ''),
        price: validPrice,
        avgPrice,
        volume: Number.isFinite(volRaw) ? volRaw : 0,
      }
    })
    .filter((p) => p.time && p.price > 0)
}

export async function fetchKplSectorIntraday(sectorCode: string, day?: string, forceRefresh = false): Promise<KplIntradaySeries> {
  const ttl = isCnTradingHours() ? 15_000 : 10 * 60_000
  const key = `sec-intra:${sectorCode}:${day || 'latest'}`
  const hit = !forceRefresh && (cache.get(key)?.expires ?? 0) > Date.now()
  const data = await cachedCall(key, ttl, async () => {
    const useHist = Boolean(day)
    const raw = await serialPost(
      useHist ? HIST_URL : LIVE_URL,
      { c: 'ZhiShuL2Data', a: 'GetTrendIncremental', StockID: sectorCode, ...(day ? { Day: day } : {}) },
      useHist ? 'apphis.longhuvip.com' : 'apphwhq.longhuvip.com',
    )
    const points = parseTrendPoints(raw, false)
    const preclose = Number(raw.preclose_px ?? points[0]?.price ?? 0)
    return {
      code: sectorCode,
      date: String(raw.day ?? day ?? ''),
      preclose,
      points,
      tradingOpen: isCnTradingHours(),
      fetchedAt: new Date().toISOString(),
    }
  }, forceRefresh)
  return { ...data, cached: hit }
}

export async function fetchKplStockIntraday(stockCode: string, day?: string): Promise<KplIntradaySeries> {
  const code = stockCode.replace(/\.(SH|SZ|BJ)$/i, '').trim()
  const ttl = isCnTradingHours() ? 15_000 : 10 * 60_000
  return cachedCall(`stk-intra:${code}:${day || 'latest'}`, ttl, async () => {
    const useHist = Boolean(day)
    const payload: Record<string, string> = useHist
      ? { c: 'StockL2History', a: 'GetStockTrend', StockID: code, Day: day!.replace(/-/g, '') }
      : { c: 'StockL2Data', a: 'GetZstrend', StockID: code }
    const raw = await serialPost(
      useHist ? HIST_URL : LIVE_URL,
      payload,
      useHist ? 'apphis.longhuvip.com' : 'apphwhq.longhuvip.com',
    )
    const points = parseTrendPoints(raw, true)
    const preclose = Number(raw.preclose_px ?? points[0]?.price ?? 0)
    return { code, date: String(raw.day ?? day ?? ''), preclose, points, tradingOpen: isCnTradingHours() }
  })
}

export async function fetchKplIndexIntraday(indexCode: string, day?: string): Promise<KplIntradaySeries> {
  const code = indexCode.trim().toUpperCase()
  const ttl = isCnTradingHours() ? 15_000 : 10 * 60_000
  return cachedCall(`idx-intra:${code}:${day || 'latest'}`, ttl, async () => {
    const useHist = Boolean(day)
    const payload: Record<string, string> = useHist
      ? { c: 'StockL2History', a: 'GetStockTrend', StockID: code, Day: day!.replace(/-/g, '') }
      : { c: 'StockL2Data', a: 'GetStockTrendIncremental', Type: '1', StockID: code }
    const raw = await serialPost(
      useHist ? HIST_URL : LIVE_URL,
      payload,
      useHist ? 'apphis.longhuvip.com' : 'apphwhq.longhuvip.com',
    )
    const points = parseTrendPoints(raw, true)
    const preclose = Number(raw.preclose_px ?? points[0]?.price ?? 0)
    return { code, date: String(raw.day ?? day ?? ''), preclose, points, tradingOpen: isCnTradingHours() }
  })
}

export interface KplDepthInsight {
  mode: 'intraday' | 'post_market'
  date: string
  sign: string
  up: number
  down: number
  limitUp: number
  actualLimitUp: number
  limitDown: number
  actualLimitDown: number
  volumeWan: number
  prevVolumeWan: number
  distribution: Array<{ bucket: string; count: number }>
  expression: {
    firstBoard: number
    secondBoard: number
    thirdBoard: number
    highBoard: number
    secondRate: number
    thirdRate: number
    highRate: number
    brokenRate: number
    prevLimitUpPerf: number
    prevContPerf: number
    prevBrokenPerf: number
    comment: string
  } | null
  brokenStocks: Array<{ code: string; name: string; changePct: number; sector: string }>
  fetchedAt: string
  cached?: boolean
}

export async function fetchKplDepthInsight(day?: string, forceRefresh = false): Promise<KplDepthInsight> {
  const tradingOpen = isCnTradingHours()
  const mode: 'intraday' | 'post_market' = !day && tradingOpen ? 'intraday' : 'post_market'
  const ttl = mode === 'intraday' ? 30_000 : 10 * 60_000
  const key = `depth:${day || 'latest'}:${mode}`
  const hit = !forceRefresh && (cache.get(key)?.expires ?? 0) > Date.now()

  const data = await cachedCall(key, ttl, async () => {
    const dayParam: Record<string, string> = day ? { Day: day } : {}
    const [zfRaw, exprRaw, brokenRaw] = await Promise.all([
      serialPost(HIST_URL, { c: 'HisHomeDingPan', a: 'HisZhangFuDetail', ...dayParam }, 'apphis.longhuvip.com'),
      serialPost(HIST_URL, { c: 'HisHomeDingPan', a: 'ZhangTingExpression', ...dayParam }, 'apphis.longhuvip.com'),
      serialPost(HIST_URL, { c: 'HisHomeDingPan', a: 'HisDaBanList', Type: '0', st: '15', Index: '0', ...dayParam }, 'apphis.longhuvip.com'),
    ])
    const info = (zfRaw.info && typeof zfRaw.info === 'object' ? zfRaw.info : {}) as Record<string, unknown>
    const buckets = ['-10', '-9', '-8', '-7', '-6', '-5', '-4', '-3', '-2', '-1', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9', '10']
    const distribution = buckets.map((b) => ({ bucket: b, count: Number(info[b] ?? 0) }))
    const exprArr = Array.isArray(exprRaw.info) ? exprRaw.info : []
    const expression = exprArr.length >= 12
      ? {
          firstBoard: Number(exprArr[0] ?? 0),
          secondBoard: Number(exprArr[1] ?? 0),
          thirdBoard: Number(exprArr[2] ?? 0),
          highBoard: Number(exprArr[3] ?? 0),
          secondRate: Number(exprArr[4] ?? 0),
          thirdRate: Number(exprArr[5] ?? 0),
          highRate: Number(exprArr[6] ?? 0),
          brokenRate: Number(exprArr[7] ?? 0),
          prevLimitUpPerf: Number(exprArr[8] ?? 0),
          prevContPerf: Number(exprArr[9] ?? 0),
          prevBrokenPerf: Number(exprArr[10] ?? 0),
          comment: String(exprArr[11] ?? ''),
        }
      : null
    const brokenList = Array.isArray(brokenRaw.list) ? brokenRaw.list : []
    const brokenStocks = brokenList
      .filter((x): x is unknown[] => Array.isArray(x) && x.length >= 12)
      .slice(0, 12)
      .map((x) => ({
        code: String(x[0] ?? ''),
        name: String(x[1] ?? ''),
        changePct: Number(x[4] ?? 0),
        sector: String(x[11] ?? ''),
      }))
    return {
      mode,
      date: String(zfRaw.date ?? brokenRaw.day ?? day ?? ''),
      sign: String(info.sign ?? ''),
      up: Number(info.SZJS ?? 0),
      down: Number(info.XDJS ?? 0),
      limitUp: Number(info.ZT ?? 0),
      actualLimitUp: Number(info.SJZT ?? 0),
      limitDown: Number(info.DT ?? 0),
      actualLimitDown: Number(info.SJDT ?? 0),
      volumeWan: Number(info.qscln ?? 0),
      prevVolumeWan: Number(info.q_zrcs ?? 0),
      distribution,
      expression,
      brokenStocks,
      fetchedAt: new Date().toISOString(),
    }
  }, forceRefresh)

  return { ...data, cached: hit }
}

export interface KplNewHighPoint {
  date: string
  total: number
  added: number
}

export async function fetchKplNewHighSeries(
  days = 60,
  forceRefresh = false,
): Promise<{ items: KplNewHighPoint[]; fetchedAt: string; cached?: boolean }> {
  const safeDays = Math.min(Math.max(Math.round(days), 10), 180)
  const ttl = isCnTradingHours() ? 60_000 : 30 * 60_000
  const key = `newhigh:${safeDays}`
  const hit = !forceRefresh && (cache.get(key)?.expires ?? 0) > Date.now()
  const data = await cachedCall(key, ttl, async () => {
    const raw = await serialPost(
      HIST_URL,
      {
        c: 'StockNewHigh',
        a: 'GetDayNewHigh_W28',
        st: String(safeDays),
        Index: '0',
        GroupID: 'ALL',
        Type: '0_0_0_0_0',
      },
      'apphis.longhuvip.com',
    )
    const xs = Array.isArray(raw.x) ? raw.x : []
    const items: KplNewHighPoint[] = []
    for (const item of xs) {
      const parts = String(item ?? '').split('_')
      const d = parts[0] ?? ''
      if (parts.length >= 3 && d.length === 8) {
        items.push({
          date: `${d.slice(0, 4)}-${d.slice(4, 6)}-${d.slice(6, 8)}`,
          total: Number(parts[1] ?? 0),
          added: Number(parts[2] ?? 0),
        })
      }
    }
    return { items, fetchedAt: new Date().toISOString() }
  }, forceRefresh)
  return { ...data, cached: hit }
}

export interface KplLadderStock {
  code: string
  name: string
  tips: string
}

export interface KplFullLadder {
  mode: 'intraday' | 'post_market'
  date: string
  marketLadder: Array<{ tip: string; stocks: KplLadderStock[] }>
  sectorLadder: Array<{
    code: string
    name: string
    count: number
    reason: string
    groups: Array<{ type: string; stocks: KplLadderStock[] }>
  }>
  fetchedAt: string
  cached?: boolean
}

export async function fetchKplFullLadder(day?: string, forceRefresh = false): Promise<KplFullLadder> {
  const tradingOpen = isCnTradingHours()
  const mode: 'intraday' | 'post_market' = !day && tradingOpen ? 'intraday' : 'post_market'
  const useHist = Boolean(day)
  const ttl = mode === 'intraday' ? 30_000 : 10 * 60_000
  const key = `full-ladder:${day || 'latest'}:${mode}`
  const hit = !forceRefresh && (cache.get(key)?.expires ?? 0) > Date.now()
  const data = await cachedCall(key, ttl, async () => {
    const url = useHist ? HIST_URL : LIVE_URL
    const host = useHist ? 'apphis.longhuvip.com' : 'apphwhq.longhuvip.com'
    const params: Record<string, string> = day ? { Date: day } : {}
    const [sctdRaw, bkhxRaw] = await Promise.all([
      serialPost(url, { c: 'FuPanLa', a: 'GetYTFP_SCTD', ...params }, host),
      serialPost(url, { c: 'FuPanLa', a: 'GetYTFP_BKHX', ...params }, host),
    ])
    const mList = Array.isArray(sctdRaw.List) ? sctdRaw.List : []
    const marketLadder = mList
      .filter((x): x is Record<string, unknown> => Boolean(x && typeof x === 'object'))
      .map((x) => {
        const stocks = Array.isArray(x.Stocks) ? x.Stocks : []
        return {
          tip: String(x.Tip ?? ''),
          stocks: stocks
            .filter((s): s is Record<string, unknown> => Boolean(s && typeof s === 'object'))
            .map((s) => ({
              code: String(s.StockID ?? ''),
              name: String(s.Name ?? ''),
              tips: String(s.Tips ?? ''),
            }))
            .filter((s) => s.code && s.name),
        }
      })
      .filter((g) => g.stocks.length > 0)
    const sList = Array.isArray(bkhxRaw.List) ? bkhxRaw.List : []
    const sectorLadder = sList
      .filter((x): x is Record<string, unknown> => Boolean(x && typeof x === 'object'))
      .map((x) => {
        const td = Array.isArray(x.TD) ? x.TD : []
        return {
          code: String(x.ZSCode ?? ''),
          name: String(x.ZSName ?? ''),
          count: Number(x.Count ?? 0),
          reason: String(x.Reason ?? ''),
          groups: td
            .filter((g): g is Record<string, unknown> => Boolean(g && typeof g === 'object'))
            .map((g) => {
              const ss = Array.isArray(g.Stock) ? g.Stock : []
              return {
                type: String(g.TDType ?? ''),
                stocks: ss
                  .filter((s): s is Record<string, unknown> => Boolean(s && typeof s === 'object'))
                  .map((s) => ({
                    code: String(s.StockID ?? ''),
                    name: String(s.StockName ?? ''),
                    tips: String(s.Tips ?? ''),
                  }))
                  .filter((s) => s.code && s.name),
              }
            })
            .filter((g) => g.stocks.length > 0),
        }
      })
      .filter((s) => s.code && s.name)
    return {
      mode,
      date: String(sctdRaw.Date ?? bkhxRaw.Date ?? day ?? ''),
      marketLadder,
      sectorLadder,
      fetchedAt: new Date().toISOString(),
    }
  }, forceRefresh)
  return { ...data, cached: hit }
}

export async function fetchKplLonghubang(day?: string): Promise<{ date: string; items: Array<{ code: string; name: string; changePct: string; reason: string; buyAmount: number }> }> {
  return cachedCall(`lhb:${day || 'latest'}`, 60_000, async () => {
    const payload: Record<string, string> = { c: 'LongHuBang', a: 'GetStockList', st: '20', Index: '0', Type: '2' }
    if (day) payload.Day = day
    const raw = await serialPost(LHB_URL, payload, 'applhb.longhuvip.com')
    const list = Array.isArray(raw.list) ? raw.list : []
    return {
      date: String(raw.date ?? day ?? ''),
      items: list
        .filter((x): x is Record<string, unknown> => Boolean(x && typeof x === 'object'))
        .slice(0, 15)
        .map((x) => ({
          code: String(x.ID ?? ''),
          name: String(x.Name ?? ''),
          changePct: String(x.IncreaseAmount ?? ''),
          reason: String(x.D3 ?? ''),
          buyAmount: Number(x.BuyIn ?? 0),
        })),
    }
  })
}
