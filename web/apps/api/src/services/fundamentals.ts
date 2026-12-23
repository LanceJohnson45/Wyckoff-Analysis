import type { FundamentalMetric, ValueSnapshot } from '@wyckoff/shared'
import { isCnSymbol, normalizeTickFlowSymbol } from '@wyckoff/shared'
import type { SupabaseClient } from '@supabase/supabase-js'

const CACHE_TTL_MS = 7 * 24 * 3600 * 1000
const SEC_UA = 'WyckoffAnalysis/1.0 (contact@4bug.eu.org)'
const SEC_MIN_INTERVAL_MS = 220

let secTickersPromise: Promise<Map<string, string>> | null = null
let lastSecFetchAt = 0

function finite(value: unknown): number | undefined {
  if (value == null || value === '') return undefined
  const n = Number(value)
  return Number.isFinite(n) ? n : undefined
}

function round2(n: number | undefined): number | undefined {
  return n !== undefined && Number.isFinite(n) ? Math.round(n * 100) / 100 : undefined
}

function isoDate(raw: unknown): string | undefined {
  const s = String(raw ?? '').trim()
  const m = s.match(/^(\d{4})-(\d{2})-(\d{2})/)
  return m ? `${m[1]}-${m[2]}-${m[3]}` : undefined
}

function canonicalSymbol(code: string): { symbol: string; market: 'cn' | 'us' | 'hk' } {
  const c = code.trim().toUpperCase()
  if (isCnSymbol(c)) return { symbol: normalizeTickFlowSymbol(c), market: 'cn' }
  if (/^\d{5}\.HK$/.test(c)) return { symbol: c, market: 'hk' }
  const ticker = c.replace(/\.US$/, '')
  return { symbol: `${ticker}.US`, market: 'us' }
}

async function throttleSec(): Promise<void> {
  const now = Date.now()
  const wait = SEC_MIN_INTERVAL_MS - (now - lastSecFetchAt)
  if (wait > 0) await new Promise((r) => setTimeout(r, wait))
  lastSecFetchAt = Date.now()
}

async function resolveSecCik(ticker: string): Promise<string | null> {
  if (!secTickersPromise) {
    secTickersPromise = (async () => {
      await throttleSec()
      const res = await fetch('https://www.sec.gov/files/company_tickers.json', {
        headers: { 'User-Agent': SEC_UA, Accept: 'application/json' },
      })
      if (!res.ok) throw new Error(`sec_tickers_${res.status}`)
      const data = await res.json() as Record<string, { cik_str?: number | string; ticker?: string }>
      const map = new Map<string, string>()
      for (const item of Object.values(data)) {
        const t = String(item.ticker || '').trim().toUpperCase()
        const cik = String(item.cik_str ?? '').trim()
        if (t && cik) map.set(t, cik.padStart(10, '0'))
      }
      return map
    })().catch((err) => {
      secTickersPromise = null
      throw err
    })
  }
  const map = await secTickersPromise
  const clean = ticker.replace(/\.US$/i, '').toUpperCase()
  return map.get(clean) ?? map.get(clean.replace('.', '-')) ?? map.get(clean.replace('-', '.')) ?? null
}

interface SecFact {
  start?: string
  end?: string
  val?: number
  form?: string
  filed?: string
}

const VALID_FORMS = new Set(['10-K', '10-Q', '20-F', '6-K'])

function pickGaapSeries(gaap: Record<string, { units?: Record<string, SecFact[]> }>, tags: string[], unit = 'USD'): SecFact[] {
  const merged: SecFact[] = []
  for (const tag of tags) {
    const raw = gaap[tag]?.units?.[unit]
    if (!Array.isArray(raw)) continue
    for (const f of raw) {
      if (f.form && VALID_FORMS.has(f.form) && f.end && Number.isFinite(f.val)) merged.push(f)
    }
  }
  return merged
}

function durationDays(f: SecFact): number {
  if (!f.start || !f.end) return 0
  return Math.round((Date.parse(f.end) - Date.parse(f.start)) / 86_400_000)
}

function findPriorFact(withDur: SecFact[], current: SecFact): SecFact | undefined {
  const curDur = durationDays(current)
  const targetMs = Date.parse(current.end!) - 365 * 86_400_000
  const maxGapMs = 45 * 86_400_000
  return withDur
    .filter((f) => {
      if (!f.end || f.end === current.end) return false
      if (Math.abs(durationDays(f) - curDur) > 25) return false
      return Math.abs(Date.parse(f.end) - targetMs) <= maxGapMs
    })
    .sort((a, b) => Math.abs(Date.parse(a.end!) - targetMs) - Math.abs(Date.parse(b.end!) - targetMs))[0]
}

function latestDurationPair(facts: SecFact[]): { current?: SecFact; prior?: SecFact } {
  const withDur = facts.filter((f) => durationDays(f) >= 60).sort((a, b) =>
    String(b.end).localeCompare(String(a.end)) || String(b.filed || '').localeCompare(String(a.filed || '')),
  )
  const latestEnd = withDur[0]?.end
  if (!latestEnd) return {}
  // Among facts ending at latestEnd, prefer the longest duration (full year or YTD)
  const atLatest = withDur.filter((f) => f.end === latestEnd).sort((a, b) => durationDays(b) - durationDays(a))
  const current = atLatest[0]!
  return { current, prior: findPriorFact(withDur, current) }
}

function durationPairAt(facts: SecFact[], targetEnd?: string, targetDays?: number): { current?: SecFact; prior?: SecFact } {
  if (!targetEnd || !targetDays) return latestDurationPair(facts)
  const withDur = facts.filter((f) => durationDays(f) >= 60).sort((a, b) =>
    String(b.filed || '').localeCompare(String(a.filed || '')),
  )
  const endMs = Date.parse(targetEnd)
  const current = withDur.find((f) =>
    f.end
    && Math.abs(Date.parse(f.end) - endMs) <= 10 * 86_400_000
    && Math.abs(durationDays(f) - targetDays) <= 25,
  )
  if (!current) return {}
  return { current, prior: findPriorFact(withDur, current) }
}

function latestInstant(facts: SecFact[], nearEnd?: string): SecFact | undefined {
  const sorted = [...facts].sort((a, b) =>
    String(b.end).localeCompare(String(a.end)) || String(b.filed || '').localeCompare(String(a.filed || '')),
  )
  if (nearEnd) {
    const exact = sorted.find((f) => f.end === nearEnd)
    if (exact) return exact
  }
  return sorted[0]
}

async function fetchUsFundamentalsSec(symbol: string): Promise<FundamentalMetric | null> {
  const cik = await resolveSecCik(symbol)
  if (!cik) return null
  await throttleSec()
  const res = await fetch(`https://data.sec.gov/api/xbrl/companyfacts/CIK${cik}.json`, {
    headers: { 'User-Agent': SEC_UA, Accept: 'application/json' },
  })
  if (!res.ok) return null
  const json = await res.json() as { facts?: { 'us-gaap'?: Record<string, { units?: Record<string, SecFact[]> }> } }
  const gaap = json.facts?.['us-gaap']
  if (!gaap) return null

  const revPair = latestDurationPair(pickGaapSeries(gaap, [
    'RevenueFromContractWithCustomerExcludingAssessedTax', 'Revenues', 'SalesRevenueNet', 'RevenueFromContractWithCustomerIncludingAssessedTax',
  ]))
  const anchorEnd = revPair.current?.end
  const anchorDays = revPair.current ? durationDays(revPair.current) : undefined
  const niPair = durationPairAt(pickGaapSeries(gaap, ['NetIncomeLoss', 'ProfitLoss']), anchorEnd, anchorDays)
  const gpPair = durationPairAt(pickGaapSeries(gaap, ['GrossProfit']), anchorEnd, anchorDays)
  const ocfPair = durationPairAt(pickGaapSeries(gaap, ['NetCashProvidedByUsedInOperatingActivities']), anchorEnd, anchorDays)
  const epsPair = durationPairAt(pickGaapSeries(gaap, ['EarningsPerShareBasic', 'EarningsPerShareDiluted'], 'USD/shares'), anchorEnd, anchorDays)

  const periodEnd = revPair.current?.end || niPair.current?.end
  const announceDate = revPair.current?.filed || niPair.current?.filed
  const assets = latestInstant(pickGaapSeries(gaap, ['Assets']), periodEnd)
  const liabilities = latestInstant(pickGaapSeries(gaap, ['Liabilities']), periodEnd)
  const equity = latestInstant(pickGaapSeries(gaap, ['StockholdersEquity', 'StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest']), periodEnd)
  const shares = latestInstant(pickGaapSeries(gaap, ['CommonStockSharesOutstanding', 'EntityCommonStockSharesOutstanding'], 'shares'), periodEnd)

  const rev = revPair.current?.val
  const revPrev = revPair.prior?.val
  const ni = niPair.current?.val
  const niPrev = niPair.prior?.val
  const gp = gpPair.current?.val
  const ocf = ocfPair.current?.val
  const eq = equity?.val
  const ast = assets?.val
  const liab = liabilities?.val ?? (ast !== undefined && eq !== undefined ? ast - eq : undefined)

  // Annualize ROE if reporting period is shorter than a full fiscal year
  const niDays = niPair.current ? durationDays(niPair.current) : 365
  const annualFactor = niDays > 0 && niDays < 320 ? 365 / niDays : 1

  const metrics: FundamentalMetric = {
    symbol,
    period_end: isoDate(periodEnd),
    announce_date: isoDate(announceDate),
    eps_basic: round2(epsPair.current?.val),
    bps: eq !== undefined && shares?.val && shares.val > 0 ? round2(eq / shares.val) : undefined,
    ocfps: ocf !== undefined && shares?.val && shares.val > 0 ? round2(ocf / shares.val) : undefined,
    roe: ni !== undefined && eq && eq > 0 ? round2((ni * annualFactor / eq) * 100) : undefined,
    revenue_yoy: rev !== undefined && revPrev && Math.abs(revPrev) > 0 ? round2(((rev - revPrev) / Math.abs(revPrev)) * 100) : undefined,
    net_income_yoy: ni !== undefined && niPrev && Math.abs(niPrev) > 0 ? round2(((ni - niPrev) / Math.abs(niPrev)) * 100) : undefined,
    gross_margin: gp !== undefined && rev && rev > 0 ? round2((gp / rev) * 100) : undefined,
    net_margin: ni !== undefined && rev && rev > 0 ? round2((ni / rev) * 100) : undefined,
    debt_to_asset_ratio: liab !== undefined && ast && ast > 0 ? round2((liab / ast) * 100) : undefined,
    operating_cash_to_revenue: ocf !== undefined && rev && rev > 0 ? round2((ocf / rev) * 100) : undefined,
  }
  const hasAny = [metrics.roe, metrics.revenue_yoy, metrics.net_income_yoy, metrics.gross_margin, metrics.net_margin, metrics.debt_to_asset_ratio].some((v) => v !== undefined)
  return hasAny ? metrics : null
}

async function fetchCnFundamentalsEastMoney(symbol: string): Promise<FundamentalMetric | null> {
  const filter = encodeURIComponent(`(SECUCODE="${symbol}")`)
  const url = `https://datacenter.eastmoney.com/securities/api/data/get?type=RPT_F10_FINANCE_MAINFINADATA&sty=ALL&filter=${filter}&p=1&ps=1&sr=-1&st=REPORT_DATE`
  const res = await fetch(url, { headers: { 'User-Agent': 'Mozilla/5.0' } })
  if (!res.ok) return null
  const json = await res.json() as { result?: { data?: Record<string, unknown>[] } }
  const row = json.result?.data?.[0]
  if (!row) return null

  const ocfps = finite(row.MGJYXJJE)
  const revenue = finite(row.TOTALOPERATEREVE)
  const netOcf = finite(row.NETCASH_OPERATE) ?? (ocfps !== undefined && finite(row.TOTAL_SHARE) ? ocfps * Number(row.TOTAL_SHARE) : undefined)
  const ocfToRev = finite(row.JYXJLR_YYSR) ?? (netOcf !== undefined && revenue && revenue > 0 ? (netOcf / revenue) * 100 : undefined)

  const metrics: FundamentalMetric = {
    symbol,
    period_end: isoDate(row.REPORT_DATE),
    announce_date: isoDate(row.NOTICE_DATE),
    eps_basic: round2(finite(row.EPSJB)),
    bps: round2(finite(row.BPS)),
    ocfps: round2(ocfps),
    roe: round2(finite(row.ROEJQ)),
    roe_diluted: round2(finite(row.ROEKCJQ)),
    revenue_yoy: round2(finite(row.TOTALOPERATEREVETZ)),
    net_income_yoy: round2(finite(row.PARENTNETPROFITTZ)),
    gross_margin: round2(finite(row.XSMLL)),
    net_margin: round2(finite(row.XSJLL)),
    debt_to_asset_ratio: round2(finite(row.ZCFZL)),
    operating_cash_to_revenue: round2(ocfToRev),
    inventory_turnover: round2(finite(row.CHZZL)),
  }
  const hasAny = [metrics.roe, metrics.revenue_yoy, metrics.net_income_yoy, metrics.gross_margin, metrics.net_margin, metrics.debt_to_asset_ratio].some((v) => v !== undefined)
  return hasAny ? metrics : null
}

export async function getOrFetchFundamentals(
  supabase: SupabaseClient,
  rawCode: string,
): Promise<ValueSnapshot> {
  const { symbol, market } = canonicalSymbol(rawCode)
  const nowIso = new Date().toISOString()
  if (market === 'hk') {
    return { symbol, source: 'none', metrics: null, reason: 'unsupported-market', fetched_at: nowIso }
  }

  const { data: cached } = await supabase
    .from('stock_fundamental_cache')
    .select('source, metrics, fetched_at')
    .eq('symbol', symbol)
    .maybeSingle()

  if (cached?.metrics && cached.fetched_at) {
    const age = Date.now() - Date.parse(String(cached.fetched_at))
    if (Number.isFinite(age) && age >= 0 && age < CACHE_TTL_MS) {
      return {
        symbol,
        source: cached.source as ValueSnapshot['source'],
        metrics: cached.metrics as FundamentalMetric,
        fetched_at: String(cached.fetched_at),
      }
    }
  }

  let metrics: FundamentalMetric | null = null
  const source: ValueSnapshot['source'] = market === 'us' ? 'sec_edgar' : 'eastmoney'
  try {
    metrics = market === 'us'
      ? await fetchUsFundamentalsSec(symbol)
      : await fetchCnFundamentalsEastMoney(symbol)
  } catch {
    metrics = null
  }

  if (metrics) {
    await supabase.from('stock_fundamental_cache').upsert({
      symbol,
      market,
      source,
      metrics,
      fetched_at: nowIso,
    }, { onConflict: 'symbol' }).then(() => {}, () => {})
    return { symbol, source, metrics, fetched_at: nowIso }
  }

  // Fallback to stale cache if upstream failed transiently
  if (cached?.metrics) {
    return {
      symbol,
      source: cached.source as ValueSnapshot['source'],
      metrics: cached.metrics as FundamentalMetric,
      fetched_at: String(cached.fetched_at || nowIso),
    }
  }

  return { symbol, source: 'none', metrics: null, reason: 'not-found', fetched_at: nowIso }
}
