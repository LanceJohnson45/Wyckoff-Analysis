import { useQuery } from '@tanstack/react-query'
import { AlertTriangle, ShieldAlert, ShieldCheck } from 'lucide-react'
import { apiUrl } from '@/lib/api-url'
import { supabase } from '@/lib/supabase'

interface EventRiskFlag {
  level: 'high' | 'medium' | 'low'
  tag: string
  detail: string
}

interface OfficialNotice {
  date: string
  title: string
  category: string
  url?: string
}

interface EventRiskReport {
  symbol: string
  market: 'cn' | 'us'
  level: 'high' | 'medium' | 'low'
  source: string
  industry?: string
  earningsDate?: string | null
  flags: EventRiskFlag[]
  notices: OfficialNotice[]
}

export function EventRiskBanner({ symbol }: { symbol: string }) {
  const code = symbol.trim().toUpperCase()
  const query = useQuery({
    queryKey: ['event-risk', code],
    enabled: code.length >= 1 && /^[A-Z0-9.-]+$/.test(code),
    staleTime: 10 * 60 * 1000,
    retry: false,
    queryFn: async () => {
      const { data: { session } } = await supabase.auth.getSession()
      if (!session?.access_token) return null
      const resp = await fetch(apiUrl(`/api/market/event-risk?symbol=${encodeURIComponent(code)}` as `/api/${string}`), {
        headers: { Authorization: `Bearer ${session.access_token}` },
      })
      if (!resp.ok) return null
      return (await resp.json()) as EventRiskReport
    },
  })

  const report = query.data
  if (!report) return null
  const tone = report.level === 'high'
    ? 'border-rose-500/35 bg-rose-500/10 text-rose-900 dark:text-rose-200'
    : report.level === 'medium'
      ? 'border-amber-500/35 bg-amber-500/10 text-amber-900 dark:text-amber-200'
      : 'border-emerald-500/30 bg-emerald-500/10 text-emerald-900 dark:text-emerald-200'
  const Icon = report.level === 'high' ? ShieldAlert : report.level === 'medium' ? AlertTriangle : ShieldCheck
  const summaryText = report.level === 'high'
    ? '高危事件排雷命中（建议暂缓开仓或重点核查）'
    : report.level === 'medium'
      ? '近期公告存在留意事项'
      : '近 45~60 日官方公告未触发高危关键字'

  return (
    <details className={`mt-3 rounded-lg border px-3 py-2 text-xs ${tone}`}>
      <summary className="flex cursor-pointer flex-wrap items-center gap-2 font-medium">
        <Icon size={14} className="shrink-0" />
        <span>事件排雷（{report.source === 'cninfo' ? '巨潮官方公告' : 'SEC EDGAR + 财报日历'}）：{summaryText}</span>
        {report.flags.map((f) => (
          <span key={f.tag} className="rounded bg-background/70 px-1.5 py-0.5 text-[11px] font-semibold">
            {f.tag}
          </span>
        ))}
        {report.earningsDate && <span className="opacity-80">下次财报：{report.earningsDate}</span>}
        {report.industry && <span className="opacity-80">行业：{report.industry}</span>}
      </summary>
      <div className="mt-2 space-y-1 border-t border-current/15 pt-2">
        {report.flags.map((f) => (
          <p key={`${f.tag}-${f.detail}`} className="leading-5">
            <strong>[{f.level === 'high' ? '高危' : '留意'}] {f.tag}</strong>：{f.detail}
          </p>
        ))}
        {report.notices.length > 0 && (
          <div className="pt-1">
            <p className="mb-1 font-medium opacity-85">近期官方公告 / 披露（最近 {report.notices.length} 条）：</p>
            <ul className="space-y-0.5">
              {report.notices.slice(0, 8).map((n, idx) => (
                <li key={`${n.date}-${idx}`} className="flex items-start gap-2 opacity-90">
                  <span className="shrink-0 tabular-nums opacity-75">{n.date}</span>
                  {n.url ? (
                    <a href={n.url} target="_blank" rel="noopener noreferrer" className="hover:underline">
                      {n.title}
                    </a>
                  ) : (
                    <span>{n.title}</span>
                  )}
                </li>
              ))}
            </ul>
          </div>
        )}
      </div>
    </details>
  )
}
