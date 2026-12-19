import { Hono } from 'hono'
import type { NewsChartEvent, NewsEventKind, NewsSentiment } from '@wyckoff/shared'
import type { Env } from '../app'
import { authMiddleware } from '../middleware/auth'
import { getEventRiskReport, type OfficialNotice } from '../services/event-risk'

export const newsEventsRoutes = new Hono<{ Bindings: Env }>()
newsEventsRoutes.use('*', authMiddleware)

function classifyKind(title: string, category: string): NewsEventKind | null {
  const text = `${category} ${title}`
  if (/问询函|监管函|警示函|立案|处罚|证监会|NT\s*10-/i.test(text)) return 'regulatory'
  if (/退市|\*ST|风险警示|违规|诉讼|仲裁|异常波动|424B5|S-3|F-3/i.test(text)) return 'risk'
  if (/10-K|10-Q|年报|中报|一季报|三季报|业绩|预亏|预增|预减|扭亏|earnings/i.test(text)) return 'earnings'
  if (/减持|增持|回购|股权激励|解禁|限售股上市|Form\s*4/i.test(text)) return 'holder'
  if (/中标|重大合同|签订.*合同|收购|并购|重组|向特定对象发行|定增|战略投资|对外投资|8-K/i.test(text)) return 'deal'
  return null
}

function classifySentiment(title: string): NewsSentiment {
  if (/预增|扭亏|增持|回购|中标|获批|盈利/i.test(title)) return 'bullish'
  if (/预亏|首亏|减持|问询函|监管函|警示函|立案|退市|风险|诉讼|违约|延期|NT\s*10-/i.test(title)) return 'bearish'
  return 'unknown'
}

function alignSession(rawDate: string, sessions: string[]): string | null {
  if (!sessions.length) return rawDate
  if (sessions.includes(rawDate)) return rawDate
  return sessions.find((s) => s >= rawDate) ?? null
}

function mapNoticeToEvent(
  notice: OfficialNotice,
  source: string,
  sessions: string[],
  start: string,
  end: string,
): NewsChartEvent | null {
  if (!notice.date) return null
  if (/独立董事|法律意见书|章程|制度|管理办法|议事规则|专门委员会|股东大会.*通知|董事会决议|监事会决议/.test(notice.title)) {
    return null
  }
  if ((start && notice.date < start) || (end && notice.date > end)) return null
  const aligned = alignSession(notice.date, sessions)
  if (!aligned) return null
  const kind = classifyKind(notice.title, notice.category)
  if (!kind) return null
  return {
    date: aligned,
    kind,
    sentiment: classifySentiment(notice.title),
    title: notice.title,
    summary: `${notice.category} · ${notice.date}`,
    source,
    url: notice.url || '',
    score: kind === 'regulatory' ? 5 : kind === 'risk' || kind === 'earnings' ? 4 : 3,
  }
}

newsEventsRoutes.get('/', async (c) => {
  const code = String(c.req.query('code') || '').trim().toUpperCase()
  const start = String(c.req.query('start') || '').trim()
  const end = String(c.req.query('end') || '').trim()
  const sessions = String(c.req.query('sessions') || '')
    .split(',')
    .map((s) => s.trim())
    .filter((s) => /^\d{4}-\d{2}-\d{2}$/.test(s))
    .sort()

  if (!code || code.length > 32) {
    return c.json({ events: [] }, 400)
  }
  try {
    const report = await getEventRiskReport(code)
    const byDate = new Map<string, NewsChartEvent>()
    for (const notice of report.notices) {
      const mapped = mapNoticeToEvent(notice, report.source, sessions, start, end)
      if (!mapped) continue
      const existing = byDate.get(mapped.date)
      if (!existing || mapped.score > existing.score) byDate.set(mapped.date, mapped)
    }
    const events = [...byDate.values()].sort((a, b) => b.date.localeCompare(a.date)).slice(0, 8)
    return c.json({ events }, 200, { 'Cache-Control': 'private, max-age=300' })
  } catch {
    return c.json({ events: [] }, 200)
  }
})
