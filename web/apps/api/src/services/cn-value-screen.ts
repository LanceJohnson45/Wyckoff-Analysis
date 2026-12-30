/**
 * A 股基本面价值质量选股（行业差异化 PR + 高股息/低估 + 3年现金流含金量 + Piotroski F-Score）。
 * 全部走东方财富免费公开接口 + 30 分钟内存缓存，零付费依赖。
 */

import { fetchCnFundamentalsEastMoney } from './fundamentals'

const EM_VALUE_LIST_URL =
  'https://push2.eastmoney.com/api/qt/clist/get'
  + '?pn=1&pz=200&po=1&np=1&ut=bd1d9ddb04089700cf9c27f6f7426281&fltt=2&invt=2'
  + '&fid=f20&fs=m:0+t:6,m:0+t:80,m:1+t:2,m:1+t:23'
  + '&fields=f12,f14,f2,f3,f9,f20,f23,f26,f37,f100'

const CYCLICAL_KEYWORDS = ['煤炭', '石油', '油气', '化肥', '化学', '化工', '钢铁', '有色', '小金属', '贵金属', '航运', '水泥', '建材', '玻璃', '房地产', '农牧', '电力', '造纸', '采掘']
const FINANCIAL_KEYWORDS = ['银行', '保险', '证券', '多元金融']

export interface CnValuePick {
  code: string
  name: string
  industry: string
  isCyclical: boolean
  price: number
  totalMvYi: number
  peTtm: number
  pb: number
  roe: number
  min5Roe?: number
  prEff: number
  fScore?: number
  fScoreRating?: string
  ocfNi3yOk?: boolean
  ocfNi3yYears?: number
  riskFlags: string[]
}

export interface CnValueScreenResult {
  asOf: string
  scanned: number
  qualified: number
  picks: CnValuePick[]
  fetchedAt: string
  cached: boolean
}

let valueCache: { expires: number; value: CnValueScreenResult } | null = null

function listedDaysAgo(listDateRaw: unknown): number {
  const s = String(listDateRaw ?? '').trim()
  if (!/^\d{8}$/.test(s)) return 0
  const ms = Date.parse(`${s.slice(0, 4)}-${s.slice(4, 6)}-${s.slice(6, 8)}`)
  return Number.isFinite(ms) ? Math.floor((Date.now() - ms) / 86_400_000) : 0
}

export async function fetchCnValueScreen(forceRefresh = false): Promise<CnValueScreenResult> {
  if (!forceRefresh && valueCache && valueCache.expires > Date.now()) {
    return { ...valueCache.value, cached: true }
  }
  const resp = await fetch(EM_VALUE_LIST_URL, {
    headers: { 'User-Agent': 'Mozilla/5.0', Referer: 'https://quote.eastmoney.com/' },
  })
  if (!resp.ok) throw new Error(`em_value_list_${resp.status}`)
  const json = (await resp.json()) as { data?: { diff?: Record<string, unknown>[] } }
  const diff = json?.data?.diff ?? []

  // 第一层粗筛：上市 >= 365 天、非 ST、PB > 0、0 < PE_TTM < 22、ROE >= 10%、PR1 < 1.3
  const candidates = diff
    .map((r) => ({
      code: String(r.f12 ?? '').trim(),
      name: String(r.f14 ?? '').trim(),
      price: Number(r.f2 ?? 0),
      peTtm: Number(r.f9 ?? 0),
      totalMvYi: Math.round((Number(r.f20 ?? 0) / 1e8) * 10) / 10,
      pb: Number(r.f23 ?? 0),
      roe: Number(r.f37 ?? 0),
      industry: String(r.f100 ?? '').trim() || '其他',
      listedDays: listedDaysAgo(r.f26),
    }))
    .filter((c) =>
      /^\d{6}$/.test(c.code)
      && !c.name.includes('ST')
      && !c.name.includes('退')
      && c.listedDays >= 365
      && c.price > 0
      && c.pb > 0
      && c.peTtm > 0 && c.peTtm < 22
      && c.roe >= 10
      && c.peTtm / c.roe < 1.3,
    )
    .sort((a, b) => a.peTtm / a.roe - b.peTtm / b.roe)
    .slice(0, 18)

  const enriched: CnValuePick[] = []
  for (const c of candidates) {
    enriched.push(await enrichValueCandidate(c))
  }
  const qualified = enriched
    .filter((x) => x.prEff > 0 && x.prEff <= 1.2)
    .sort((a, b) => Number(Boolean(b.ocfNi3yOk)) - Number(Boolean(a.ocfNi3yOk)) || (b.fScore ?? 0) - (a.fScore ?? 0) || a.prEff - b.prEff)
  const value: CnValueScreenResult = {
    asOf: new Intl.DateTimeFormat('en-CA', { timeZone: 'Asia/Shanghai' }).format(new Date()),
    scanned: candidates.length,
    qualified: qualified.length,
    picks: qualified.slice(0, 10),
    fetchedAt: new Date().toISOString(),
    cached: false,
  }
  if (value.picks.length > 0) {
    valueCache = { expires: Date.now() + 30 * 60_000, value }
  }
  return value
}

async function enrichValueCandidate(c: {
  code: string; name: string; price: number; peTtm: number; totalMvYi: number; pb: number; roe: number; industry: string
}): Promise<CnValuePick> {
  const suffix = c.code.startsWith('6') ? 'SH' : c.code.startsWith('8') || c.code.startsWith('4') || c.code.startsWith('92') ? 'BJ' : 'SZ'
  const f10 = await fetchCnFundamentalsEastMoney(`${c.code}.${suffix}`).catch(() => null)
  const isCyclical = CYCLICAL_KEYWORDS.some((kw) => c.industry.includes(kw))
  const roe = f10?.roe ?? c.roe
  const min5Roe = f10?.min5_roe
  const pr1 = roe > 0 ? c.peTtm / roe : 99
  const prCycle = min5Roe && min5Roe > 0 ? c.pb / ((min5Roe / 100) ** 2 * 100) : pr1
  const prEff = Math.round((isCyclical ? prCycle : pr1) * 100) / 100
  const riskFlags = [...(f10?.risk_flags ?? [])]
  if (FINANCIAL_KEYWORDS.some((kw) => c.industry.includes(kw))) {
    riskFlags.unshift('金融股经营现金流受存款/资金运作主导，FCF口径仅供参考')
  }
  return {
    code: c.code,
    name: c.name,
    industry: c.industry,
    isCyclical,
    price: c.price,
    totalMvYi: c.totalMvYi,
    peTtm: Math.round(c.peTtm * 100) / 100,
    pb: Math.round(c.pb * 100) / 100,
    roe: Math.round(roe * 100) / 100,
    min5Roe,
    prEff,
    fScore: f10?.f_score,
    fScoreRating: f10?.f_score_rating,
    ocfNi3yOk: f10?.ocf_ni_3y_ok,
    ocfNi3yYears: f10?.ocf_ni_3y_years,
    riskFlags,
  }
}
