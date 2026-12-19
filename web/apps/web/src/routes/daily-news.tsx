import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { ExternalLink, Newspaper, RefreshCw } from 'lucide-react'
import { apiUrl } from '@/lib/api-url'
import { supabase } from '@/lib/supabase'
import { WyckoffLoading } from '@/components/loading'
import { DailyNewsAiPanel } from '@/components/daily-news-ai'

interface DailyNewsItem {
  id: string
  title: string
  date: string
  url: string
}

interface DailyNewsArticle {
  id: string
  title: string
  publishedAt: string
  url: string
  sections: Array<{ heading: string; lines: string[] }>
}

async function fetchWithAuth<T>(path: `/api/${string}`): Promise<T> {
  const { data: { session } } = await supabase.auth.getSession()
  const resp = await fetch(apiUrl(path), {
    headers: session?.access_token ? { Authorization: `Bearer ${session.access_token}` } : {},
  })
  if (!resp.ok) throw new Error(`HTTP ${resp.status}`)
  return (await resp.json()) as T
}

export function DailyNewsPage() {
  const [page, setPage] = useState(1)
  const [selectedId, setSelectedId] = useState<string | null>(null)

  const listQuery = useQuery({
    queryKey: ['daily-news-list', page],
    queryFn: () => fetchWithAuth<{ page: number; items: DailyNewsItem[] }>(`/api/daily-news?page=${page}`),
    staleTime: 5 * 60 * 1000,
  })

  const activeId = selectedId || listQuery.data?.items[0]?.id || null
  const articleQuery = useQuery({
    queryKey: ['daily-news-article', activeId],
    enabled: Boolean(activeId),
    queryFn: () => fetchWithAuth<DailyNewsArticle>(`/api/daily-news/${activeId}`),
    staleTime: 30 * 60 * 1000,
  })

  return (
    <div className="flex h-full min-h-0 flex-col p-4 sm:p-6">
      <header className="mb-4 flex shrink-0 flex-wrap items-center justify-between gap-3 border-b border-border pb-3">
        <div className="flex items-center gap-3">
          <span className="flex h-9 w-9 items-center justify-center rounded-lg bg-primary/10 text-primary">
            <Newspaper size={18} />
          </span>
          <div>
            <h1 className="text-xl font-semibold tracking-tight">每日资讯</h1>
            <p className="text-xs text-muted-foreground">来源：开盘啦最新资讯（结构化正则解析，纯文本安全展示）</p>
          </div>
        </div>
        <button
          type="button"
          onClick={() => { void listQuery.refetch(); if (activeId) void articleQuery.refetch() }}
          className="inline-flex items-center gap-1.5 rounded-lg border border-border px-3 py-1.5 text-xs hover:bg-muted"
        >
          <RefreshCw size={13} /> 刷新
        </button>
      </header>

      <div className="grid min-h-0 flex-1 gap-4 lg:grid-cols-[340px_1fr]">
        <section className="flex min-h-0 flex-col rounded-xl border border-border bg-card/40">
          <div className="min-h-0 flex-1 divide-y divide-border/60 overflow-auto">
            {listQuery.isLoading && <div className="p-6"><WyckoffLoading /></div>}
            {listQuery.isError && <p className="p-4 text-xs text-destructive">资讯列表读取失败，请点击刷新重试。</p>}
            {listQuery.data?.items.map((item) => {
              const selected = item.id === activeId
              return (
                <button
                  key={item.id}
                  type="button"
                  onClick={() => setSelectedId(item.id)}
                  className={`block w-full px-4 py-3 text-left transition-colors ${
                    selected ? 'bg-primary/10 text-foreground' : 'hover:bg-muted/50'
                  }`}
                >
                  <div className={`text-sm leading-5 ${selected ? 'font-semibold text-primary' : 'font-medium'}`}>
                    {item.title}
                  </div>
                  {item.date && <div className="mt-1 text-[11px] text-muted-foreground tabular-nums">{item.date}</div>}
                </button>
              )
            })}
          </div>
          <div className="flex shrink-0 items-center justify-between border-t border-border px-3 py-2 text-xs">
            <button
              type="button"
              disabled={page <= 1}
              onClick={() => { setPage((p) => Math.max(1, p - 1)); setSelectedId(null) }}
              className="rounded border border-border px-2.5 py-1 hover:bg-muted disabled:opacity-40"
            >
              上一页
            </button>
            <span className="text-muted-foreground tabular-nums">第 {page} 页</span>
            <button
              type="button"
              disabled={(listQuery.data?.items.length ?? 0) < 10}
              onClick={() => { setPage((p) => p + 1); setSelectedId(null) }}
              className="rounded border border-border px-2.5 py-1 hover:bg-muted disabled:opacity-40"
            >
              下一页
            </button>
          </div>
        </section>

        <article className="min-h-0 overflow-auto rounded-xl border border-border bg-card/40 p-5">
          {!activeId && <p className="text-sm text-muted-foreground">请从左侧选择一篇文章查看。</p>}
          {activeId && articleQuery.isLoading && <WyckoffLoading />}
          {activeId && articleQuery.isError && <p className="text-sm text-destructive">文章解析失败，请稍后重试。</p>}
          {articleQuery.data && (
            <div className="space-y-5">
              <div className="border-b border-border pb-3">
                <h2 className="text-lg font-semibold leading-snug">{articleQuery.data.title}</h2>
                <div className="mt-2 flex flex-wrap items-center gap-3 text-xs text-muted-foreground">
                  {articleQuery.data.publishedAt && <span className="tabular-nums">{articleQuery.data.publishedAt}</span>}
                  <a
                    href={articleQuery.data.url}
                    target="_blank"
                    rel="noopener noreferrer"
                    className="inline-flex items-center gap-1 text-primary hover:underline"
                  >
                    查看原文 <ExternalLink size={12} />
                  </a>
                </div>
              </div>
              <DailyNewsAiPanel article={articleQuery.data} />
              {articleQuery.data.sections.map((sec, idx) => (
                <section key={`${sec.heading}-${idx}`} className="space-y-2">
                  <h3 className="inline-block rounded bg-primary/10 px-2 py-0.5 text-xs font-semibold text-primary">
                    【{sec.heading}】
                  </h3>
                  <div className="space-y-1.5 text-sm leading-6 text-foreground/90">
                    {sec.lines.map((line, i) => (
                      <p key={i}>{line}</p>
                    ))}
                  </div>
                </section>
              ))}
            </div>
          )}
        </article>
      </div>
    </div>
  )
}
