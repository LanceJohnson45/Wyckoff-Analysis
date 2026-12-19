import { Hono } from 'hono'
import type { Env } from '../app'
import { authMiddleware } from '../middleware/auth'

export interface DailyNewsItem {
  id: string
  title: string
  date: string
  url: string
}

export interface DailyNewsSection {
  heading: string
  lines: string[]
}

export interface DailyNewsArticle {
  id: string
  title: string
  publishedAt: string
  url: string
  sections: DailyNewsSection[]
}

const UA = 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36'
const LIST_TTL_MS = 5 * 60 * 1000
const ARTICLE_TTL_MS = 60 * 60 * 1000
const listCache = new Map<number, { expires: number; items: DailyNewsItem[] }>()
const articleCache = new Map<string, { expires: number; data: DailyNewsArticle }>()

function decodeHtml(raw: string): string {
  return raw
    .replace(/&nbsp;/g, ' ')
    .replace(/&amp;/g, '&')
    .replace(/&lt;/g, '<')
    .replace(/&gt;/g, '>')
    .replace(/&quot;/g, '"')
    .replace(/&#39;/g, "'")
    .replace(/&#(\d+);/g, (_, n) => String.fromCharCode(Number(n)))
}

function stripTags(raw: string): string {
  return decodeHtml(raw.replace(/<[^>]+>/g, ' ')).replace(/\s+/g, ' ').trim()
}

export function parseDailyNewsList(html: string): DailyNewsItem[] {
  const seen = new Set<string>()
  const items: DailyNewsItem[] = []
  const re = /href="\/article\/(\d+)"[^>]*>([\s\S]*?)<\/a>/g
  let m: RegExpExecArray | null
  while ((m = re.exec(html)) !== null) {
    const id = m[1]
    if (!id || seen.has(id)) continue
    seen.add(id)
    const rawText = stripTags(m[2])
    const dateMatch = rawText.match(/(\d{4}-\d{2}-\d{2})\s*$/)
    const date = dateMatch ? dateMatch[1] : ''
    const title = dateMatch ? rawText.slice(0, dateMatch.index).trim() : rawText
    if (!title) continue
    items.push({ id, title, date, url: `https://www.kaipanla.com/article/${id}` })
  }
  return items
}

export function parseDailyNewsArticle(id: string, html: string): DailyNewsArticle {
  const titleMatch = html.match(/<h1[^>]*>([\s\S]*?)<\/h1>/i) || html.match(/<title[^>]*>([\s\S]*?)<\/title>/i)
  const title = titleMatch ? stripTags(titleMatch[1]) : `文章 ${id}`
  const timeMatch = html.match(/时间[：:]\s*(\d{4}-\d{2}-\d{2}(?:\s+\d{2}:\d{2})?)/)
  const publishedAt = timeMatch ? timeMatch[1].trim() : ''

  const bodyMatch = html.match(/<div[^>]*class="[^"]*kplart_content[^"]*"[^>]*>([\s\S]*?)<\/div>/i)
  const rawBody = bodyMatch ? bodyMatch[1] : ''
  const cleaned = decodeHtml(
    rawBody
      .replace(/<script[\s\S]*?<\/script>/gi, '')
      .replace(/<style[\s\S]*?<\/style>/gi, '')
      .replace(/<br\s*\/?>|<\/p>|<\/div>|<\/li>|<\/h[1-6]>/gi, '\n')
      .replace(/<[^>]+>/g, ''),
  )

  const sections: DailyNewsSection[] = []
  let current: DailyNewsSection = { heading: '正文', lines: [] }
  for (const rawLine of cleaned.split('\n')) {
    const line = rawLine.replace(/\s+/g, ' ').trim()
    if (!line) continue
    if (/^【[^】]{1,20}】$/.test(line)) {
      if (current.lines.length > 0 || current.heading !== '正文') sections.push(current)
      current = { heading: line.slice(1, -1), lines: [] }
    } else {
      current.lines.push(line)
    }
  }
  if (current.lines.length > 0) sections.push(current)

  return { id, title, publishedAt, url: `https://www.kaipanla.com/article/${id}`, sections }
}

async function fetchHtml(url: string): Promise<string> {
  const controller = new AbortController()
  const timer = setTimeout(() => controller.abort(), 8000)
  try {
    const resp = await fetch(url, { headers: { 'User-Agent': UA, Accept: 'text/html' }, signal: controller.signal })
    if (!resp.ok) throw new Error(`upstream ${resp.status}`)
    return await resp.text()
  } finally {
    clearTimeout(timer)
  }
}

export const dailyNewsRoutes = new Hono<{ Bindings: Env }>()
dailyNewsRoutes.use('*', authMiddleware)

dailyNewsRoutes.get('/', async (c) => {
  const rawPage = Number(c.req.query('page') || '1')
  const page = Number.isInteger(rawPage) && rawPage >= 1 && rawPage <= 20 ? rawPage : 1
  const cached = listCache.get(page)
  if (cached && cached.expires > Date.now()) {
    return c.json({ page, items: cached.items }, 200)
  }
  try {
    const html = await fetchHtml(`https://www.kaipanla.com/latest-news/${page}`)
    const items = parseDailyNewsList(html)
    listCache.set(page, { expires: Date.now() + LIST_TTL_MS, items })
    return c.json({ page, items }, 200)
  } catch {
    return c.json({ error: '每日资讯列表获取失败，请稍后重试' }, 502)
  }
})

dailyNewsRoutes.get('/:id', async (c) => {
  const id = String(c.req.param('id') || '').trim()
  if (!/^\d{1,12}$/.test(id)) return c.json({ error: '文章编号无效' }, 400)
  const cached = articleCache.get(id)
  if (cached && cached.expires > Date.now()) {
    return c.json(cached.data, 200)
  }
  try {
    const html = await fetchHtml(`https://www.kaipanla.com/article/${id}`)
    const data = parseDailyNewsArticle(id, html)
    articleCache.set(id, { expires: Date.now() + ARTICLE_TTL_MS, data })
    return c.json(data, 200)
  } catch {
    return c.json({ error: '文章解析失败，请稍后重试' }, 502)
  }
})
