/**
 * 东方财富盘中实时涨停池（免登录、实时更新）。
 */

import { isCnTradingHours } from './kaipanla'

const EM_ZT_URL = 'https://push2ex.eastmoney.com/getTopicZTPool'
const EM_UT = '7eea3edcaed734bea9cbfc24409ed989'

export interface LiveZtStock {
  code: string
  name: string
  price: number
  changePct: number
  boards: number
  boardText: string
  sealAmount: number
  firstSealTime: string
  brokenCount: number
  sector: string
}

export interface LiveZtSectorGroup {
  sector: string
  count: number
  totalSealAmount: number
  stocks: LiveZtStock[]
}

export interface LiveZtPoolResult {
  date: string
  total: number
  groups: LiveZtSectorGroup[]
  stocks: LiveZtStock[]
  fetchedAt: string
  cached: boolean
}

const ztCache = new Map<string, { expires: number; value: LiveZtPoolResult }>()

function cnTodayIso(): string {
  return new Intl.DateTimeFormat('en-CA', {
    timeZone: 'Asia/Shanghai',
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
  }).format(new Date())
}

function shiftIsoDay(iso: string, deltaDays: number): string {
  const [y, m, d] = iso.split('-').map(Number)
  const dt = new Date(Date.UTC(y, m - 1, d + deltaDays))
  return dt.toISOString().slice(0, 10)
}

function fmtSealTime(raw: unknown): string {
  const s = String(raw ?? '').padStart(6, '0')
  return s.length >= 6 ? `${s.slice(0, 2)}:${s.slice(2, 4)}:${s.slice(4, 6)}` : ''
}

function parsePoolRow(row: Record<string, unknown>): LiveZtStock {
  const boards = Math.max(1, Number(row.lbc ?? 1) || 1)
  const zttj = row.zttj && typeof row.zttj === 'object' ? (row.zttj as Record<string, unknown>) : null
  const days = Number(zttj?.days ?? 0)
  const ct = Number(zttj?.ct ?? 0)
  const boardText = boards > 1 ? `${boards}连板` : days > 1 && ct > 1 ? `${days}天${ct}板` : '首板'
  return {
    code: String(row.c ?? '').trim(),
    name: String(row.n ?? '').trim(),
    price: Number(row.p ?? 0) / 1000,
    changePct: Number(row.zdp ?? 0),
    boards,
    boardText,
    sealAmount: Number(row.fund ?? 0),
    firstSealTime: fmtSealTime(row.fbt),
    brokenCount: Number(row.zbc ?? 0),
    sector: String(row.hybk ?? '').trim() || '其他',
  }
}

async function fetchOneDay(ymd: string, explicitDay = false): Promise<{ qdate: string; stocks: LiveZtStock[] } | null> {
  const url = `${EM_ZT_URL}?ut=${EM_UT}&dpt=wz.ztzt&Pageindex=0&pagesize=200&sort=fbt:asc&date=${ymd}`
  const controller = new AbortController()
  const timer = setTimeout(() => controller.abort(), 8000)
  try {
    const resp = await fetch(url, {
      headers: { Referer: 'https://quote.eastmoney.com/', 'User-Agent': 'Mozilla/5.0' },
      signal: controller.signal,
    })
    if (!resp.ok) throw new Error(`eastmoney HTTP ${resp.status}`)
    const json = (await resp.json()) as { data?: { qdate?: number; pool?: Record<string, unknown>[] } | null }
    const pool = json?.data?.pool
    if (!Array.isArray(pool) || pool.length === 0) return null
    // 东财历史查询时 qdate 仍可能返回最新交易日，显式查历史日以请求日期为准。
    const q = explicitDay ? ymd : String(json?.data?.qdate ?? ymd)
    const iso = q.length === 8 ? `${q.slice(0, 4)}-${q.slice(4, 6)}-${q.slice(6, 8)}` : ymd
    const stocks = pool.map(parsePoolRow).filter((s) => s.code && s.name)
    return stocks.length > 0 ? { qdate: iso, stocks } : null
  } finally {
    clearTimeout(timer)
  }
}

function groupBySector(stocks: LiveZtStock[]): LiveZtSectorGroup[] {
  const map = new Map<string, LiveZtStock[]>()
  for (const s of stocks) {
    const arr = map.get(s.sector) ?? []
    arr.push(s)
    map.set(s.sector, arr)
  }
  return [...map.entries()]
    .map(([sector, list]) => {
      const sorted = [...list].sort((a, b) => b.boards - a.boards || a.firstSealTime.localeCompare(b.firstSealTime))
      const totalSealAmount = sorted.reduce((acc, x) => acc + (Number.isFinite(x.sealAmount) ? x.sealAmount : 0), 0)
      return { sector, count: sorted.length, totalSealAmount, stocks: sorted }
    })
    .sort((a, b) => b.count - a.count || b.totalSealAmount - a.totalSealAmount)
}

export async function fetchEastmoneyLiveZtPool(day?: string, forceRefresh = false): Promise<LiveZtPoolResult> {
  const key = `em-zt:${day || 'latest'}`
  const hit = ztCache.get(key)
  if (!forceRefresh && hit && hit.expires > Date.now()) {
    return { ...hit.value, cached: true }
  }
  const baseDay = day || cnTodayIso()
  const maxStep = day ? 1 : 6
  let found: { qdate: string; stocks: LiveZtStock[] } | null = null
  for (let i = 0; i < maxStep; i++) {
    const target = shiftIsoDay(baseDay, -i).replace(/-/g, '')
    found = await fetchOneDay(target, Boolean(day))
    if (found) break
  }
  const stocks = found?.stocks ?? []
  const value: LiveZtPoolResult = {
    date: found?.qdate ?? baseDay,
    total: stocks.length,
    groups: groupBySector(stocks),
    stocks: [...stocks].sort((a, b) => b.boards - a.boards || a.firstSealTime.localeCompare(b.firstSealTime)),
    fetchedAt: new Date().toISOString(),
    cached: false,
  }
  const ttl = isCnTradingHours() ? 15_000 : 5 * 60_000
  ztCache.set(key, { expires: Date.now() + ttl, value })
  return value
}
