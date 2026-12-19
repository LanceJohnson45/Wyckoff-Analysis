/**
 * 免费官方公告与事件排雷服务（A 股巨潮资讯 cninfo + 美股 SEC EDGAR / Nasdaq 财报日历）。
 *
 * 原则：
 * 1. 先做确定性关键字/行业/财报日历硬筛（high / medium / low），绝不靠猜测；
 * 2. 6 小时内存缓存 + 严格超时，防频控、不拖慢主流程；
 * 3. 返回结构化风险标签 + 最近官方公告标题，供前端排雷横幅与 LLM 对抗核查共用。
 */

export type EventRiskLevel = 'high' | 'medium' | 'low'

export interface EventRiskFlag {
  level: EventRiskLevel
  tag: string
  detail: string
}

export interface OfficialNotice {
  date: string
  title: string
  category: string
  url?: string
}

export interface EventRiskReport {
  symbol: string
  market: 'cn' | 'us'
  level: EventRiskLevel
  source: string
  industry?: string
  earningsDate?: string | null
  flags: EventRiskFlag[]
  notices: OfficialNotice[]
  fetchedAt: string
}

const CACHE_TTL_MS = 6 * 3600 * 1000
const SEC_UA = 'WyckoffAnalysis research@stock.4bug.eu.org'
const CN_HIGH_RE = /立案调查|退市|\*ST|风险警示|问询函|监管函|警示函|预亏|首亏|违规担保|资金占用|终止上市/i
const CN_MED_RE = /减持|解禁|限售股上市|质押|定增|向特定对象发行|诉讼|仲裁|异常波动|业绩.*下降/i
const US_BIOTECH_RE = /pharmaceutical|biological|biotech|medicinal/i

const reportCache = new Map<string, { expires: number; data: EventRiskReport }>()
const cnOrgCache = new Map<string, string>()
let secTickerCache: { expires: number; map: Map<string, string> } | null = null

export function classifyCnNotices(notices: OfficialNotice[]): EventRiskFlag[] {
  const flags: EventRiskFlag[] = []
  const seen = new Set<string>()
  for (const item of notices) {
    const highMatch = item.title.match(CN_HIGH_RE)
    if (highMatch && !seen.has(`h:${highMatch[0]}`)) {
      seen.add(`h:${highMatch[0]}`)
      flags.push({ level: 'high', tag: `公告高危：${highMatch[0]}`, detail: `${item.date} ${item.title}` })
      continue
    }
    const medMatch = item.title.match(CN_MED_RE)
    if (medMatch && !seen.has(`m:${medMatch[0]}`)) {
      seen.add(`m:${medMatch[0]}`)
      flags.push({ level: 'medium', tag: `公告留意：${medMatch[0]}`, detail: `${item.date} ${item.title}` })
    }
  }
  return flags.slice(0, 6)
}

export function classifyUsEvents(input: {
  industry?: string
  earningsDate?: string | null
  filings: OfficialNotice[]
  form4Count30d: number
  today?: Date
}): EventRiskFlag[] {
  const flags: EventRiskFlag[] = []
  const now = input.today ?? new Date()
  if (input.earningsDate) {
    const dt = new Date(input.earningsDate)
    if (!Number.isNaN(dt.getTime())) {
      const days = Math.ceil((dt.getTime() - now.getTime()) / 86_400_000)
      if (days >= 0 && days <= 5) {
        flags.push({ level: 'high', tag: '财报临近（禁开新仓）', detail: `预计财报日 ${input.earningsDate}（距今 ${days} 天）` })
      } else if (days > 5 && days <= 10) {
        flags.push({ level: 'medium', tag: '近期将发财报', detail: `预计财报日 ${input.earningsDate}（距今 ${days} 天）` })
      }
    }
  }
  if (input.industry && US_BIOTECH_RE.test(input.industry)) {
    flags.push({ level: 'high', tag: '生物医药/临床高波风险', detail: `SEC 行业分类：${input.industry}` })
  }
  if (input.filings.some((f) => /^NT\s*10-[QK]/i.test(f.category))) {
    flags.push({ level: 'high', tag: '财报延期公告(NT)', detail: '近期提交了财报延期披露文件' })
  }
  if (input.filings.some((f) => /^(S-3|424B5|F-3)/i.test(f.category))) {
    flags.push({ level: 'medium', tag: '增发/稀释风险(S-3/424B5)', detail: '近 45 天存在增发或储架发行备案' })
  }
  if (input.form4Count30d >= 6) {
    flags.push({ level: 'medium', tag: '高管密集交易(Form 4)', detail: `近 30 天出现 ${input.form4Count30d} 份 Form 4 申报` })
  }
  return flags
}

function overallLevel(flags: EventRiskFlag[]): EventRiskLevel {
  if (flags.some((f) => f.level === 'high')) return 'high'
  if (flags.some((f) => f.level === 'medium')) return 'medium'
  return 'low'
}

async function fetchJsonWithTimeout(url: string, init: RequestInit, timeoutMs = 6000): Promise<unknown | null> {
  const controller = new AbortController()
  const timer = setTimeout(() => controller.abort(), timeoutMs)
  try {
    const resp = await fetch(url, { ...init, signal: controller.signal })
    if (!resp.ok) return null
    return await resp.json()
  } catch {
    return null
  } finally {
    clearTimeout(timer)
  }
}

async function fetchCnEventRisk(rawSymbol: string): Promise<EventRiskReport> {
  const code = rawSymbol.replace(/\.(SH|SZ|BJ)$/i, '')
  const column = /^(000|001|002|3)/.test(code) ? 'szse' : /^(60|68)/.test(code) ? 'sse' : 'bse'
  let orgId = cnOrgCache.get(code) ?? ''
  if (!orgId) {
    const search = await fetchJsonWithTimeout('http://www.cninfo.com.cn/new/information/topSearch/query', {
      method: 'POST',
      headers: { 'Content-Type': 'application/x-www-form-urlencoded', 'User-Agent': 'Mozilla/5.0' },
      body: new URLSearchParams({ keyWord: code, maxNum: '5' }).toString(),
    })
    if (Array.isArray(search)) {
      const hit = search.find((x) => x && typeof x === 'object' && String((x as Record<string, unknown>).code) === code) as Record<string, unknown> | undefined
      if (hit?.orgId) {
        orgId = String(hit.orgId)
        cnOrgCache.set(code, orgId)
      }
    }
  }
  const stockParam = orgId ? `${code},${orgId}` : code
  const res = await fetchJsonWithTimeout('http://www.cninfo.com.cn/new/hisAnnouncement/query', {
    method: 'POST',
    headers: { 'Content-Type': 'application/x-www-form-urlencoded', 'User-Agent': 'Mozilla/5.0', Accept: 'application/json' },
    body: new URLSearchParams({ pageNum: '1', pageSize: '30', column, tabName: 'fulltext', stock: stockParam, isHLtitle: 'false' }).toString(),
  }) as { announcements?: Array<Record<string, unknown>> } | null

  const cutoff = Date.now() - 60 * 86_400_000
  const notices: OfficialNotice[] = []
  for (const row of res?.announcements ?? []) {
    if (String(row.secCode ?? '') !== code) continue
    const ts = Number(row.announcementTime ?? 0)
    if (ts && ts < cutoff) continue
    const date = ts ? new Date(ts).toISOString().slice(0, 10) : ''
    const title = String(row.announcementTitle ?? '').replace(/<[^>]+>/g, '').trim()
    const rawUrl = String(row.adjunctUrl ?? '').trim()
    notices.push({
      date,
      title,
      category: '巨潮公告',
      url: rawUrl ? (rawUrl.startsWith('http') ? rawUrl : `http://static.cninfo.com.cn/${rawUrl.replace(/^\/+/, '')}`) : undefined,
    })
  }
  const flags = classifyCnNotices(notices)
  return {
    symbol: rawSymbol,
    market: 'cn',
    level: overallLevel(flags),
    source: 'cninfo',
    flags,
    notices: notices.slice(0, 12),
    fetchedAt: new Date().toISOString(),
  }
}

async function getSecTickerMap(): Promise<Map<string, string>> {
  if (secTickerCache && secTickerCache.expires > Date.now()) return secTickerCache.map
  const raw = await fetchJsonWithTimeout('https://www.sec.gov/files/company_tickers.json', {
    headers: { 'User-Agent': SEC_UA, Accept: 'application/json' },
  }) as Record<string, { ticker?: string; cik_str?: number | string }> | null
  const map = new Map<string, string>()
  if (raw && typeof raw === 'object') {
    for (const item of Object.values(raw)) {
      const ticker = String(item?.ticker ?? '').trim().toUpperCase()
      const cik = String(item?.cik_str ?? '').trim()
      if (ticker && cik) map.set(ticker, cik.padStart(10, '0'))
    }
  }
  if (map.size > 0) secTickerCache = { expires: Date.now() + 24 * 3600 * 1000, map }
  return map
}

async function fetchUsEventRisk(rawSymbol: string): Promise<EventRiskReport> {
  const ticker = rawSymbol.replace(/\.US$/i, '').toUpperCase()
  const [tickerMap, nasdaqRaw] = await Promise.all([
    getSecTickerMap(),
    fetchJsonWithTimeout(`https://api.nasdaq.com/api/analyst/${encodeURIComponent(ticker)}/earnings-date`, {
      headers: { 'User-Agent': 'Mozilla/5.0', Accept: 'application/json' },
    }),
  ])
  const earnText = String((nasdaqRaw as { data?: { announcement?: string } } | null)?.data?.announcement ?? '')
  const earnMatch = earnText.match(/([A-Z][a-z]{2}\s+\d{1,2},\s+\d{4})/)
  const earningsDate = earnMatch ? new Date(earnMatch[1]).toISOString().slice(0, 10) : null

  const cik = tickerMap.get(ticker)
  let industry: string | undefined
  const notices: OfficialNotice[] = []
  let form4Count30d = 0
  if (cik) {
    const sub = await fetchJsonWithTimeout(`https://data.sec.gov/submissions/CIK${cik}.json`, {
      headers: { 'User-Agent': SEC_UA, Accept: 'application/json' },
    }) as { sicDescription?: string; filings?: { recent?: { form?: string[]; filingDate?: string[]; primaryDocDescription?: string[] } } } | null
    industry = sub?.sicDescription ? String(sub.sicDescription) : undefined
    const recent = sub?.filings?.recent
    const forms = recent?.form ?? []
    const dates = recent?.filingDate ?? []
    const descs = recent?.primaryDocDescription ?? []
    const cut45 = Date.now() - 45 * 86_400_000
    const cut30 = Date.now() - 30 * 86_400_000
    for (let i = 0; i < Math.min(forms.length, 40); i++) {
      const form = String(forms[i] ?? '').trim()
      const fdate = String(dates[i] ?? '').trim()
      const ts = fdate ? new Date(fdate).getTime() : 0
      if (ts < cut45) continue
      if (form === '4' && ts >= cut30) { form4Count30d += 1; continue }
      if (/^(8-K|10-Q|10-K|NT\s*10-[QK]|S-3|424B5|F-3|6-K)/i.test(form)) {
        notices.push({ date: fdate, category: form, title: `${form} ${String(descs[i] ?? '').trim()}`.trim() })
      }
    }
  }
  const flags = classifyUsEvents({ industry, earningsDate, filings: notices, form4Count30d })
  return {
    symbol: rawSymbol,
    market: 'us',
    level: overallLevel(flags),
    source: 'sec-edgar+nasdaq',
    industry,
    earningsDate,
    flags,
    notices: notices.slice(0, 12),
    fetchedAt: new Date().toISOString(),
  }
}

export async function getEventRiskReport(rawSymbol: string): Promise<EventRiskReport> {
  const symbol = rawSymbol.trim().toUpperCase()
  const cached = reportCache.get(symbol)
  if (cached && cached.expires > Date.now()) return cached.data
  const isCn = /^\d{6}(\.(SH|SZ|BJ))?$/.test(symbol)
  const data = isCn ? await fetchCnEventRisk(symbol) : await fetchUsEventRisk(symbol)
  reportCache.set(symbol, { expires: Date.now() + CACHE_TTL_MS, data })
  return data
}
