import { useQuery } from '@tanstack/react-query'
import { AlertTriangle, CheckCircle2, RefreshCw } from 'lucide-react'
import { apiUrl } from '@/lib/api-url'
import { supabase } from '@/lib/supabase'

interface SystemHealth {
  cn: { barsDate: string | null; indexDate: string | null; screenDate: string | null; hits: number; ok: boolean; issue: string | null }
  us: { barsDate: string | null; screenDate: string | null; hits: number; ok: boolean; issue: string | null }
  checkedAt: string
}

async function fetchHealth(): Promise<SystemHealth> {
  const { data: { session } } = await supabase.auth.getSession()
  const resp = await fetch(apiUrl('/api/system-health'), {
    headers: session?.access_token ? { Authorization: `Bearer ${session.access_token}` } : {},
  })
  if (!resp.ok) throw new Error(`HTTP ${resp.status}`)
  return (await resp.json()) as SystemHealth
}

function Pill({ label, value, ok }: { label: string; value: string; ok: boolean }) {
  return (
    <span className={`inline-flex items-center gap-1.5 rounded-full border px-2.5 py-0.5 text-[11px] tabular-nums ${
      ok
        ? 'border-emerald-500/30 bg-emerald-500/10 text-emerald-700 dark:text-emerald-300'
        : 'border-rose-500/40 bg-rose-500/10 font-medium text-rose-700 dark:text-rose-300'
    }`}>
      {ok ? <CheckCircle2 size={11} /> : <AlertTriangle size={11} />}
      <span>{label}</span>
      <strong>{value}</strong>
    </span>
  )
}

export function SystemHealthBar() {
  const q = useQuery({
    queryKey: ['system-health'],
    queryFn: fetchHealth,
    staleTime: 60_000,
    retry: false,
  })
  const d = q.data
  if (!d) return null
  const issues = [d.cn.issue, d.us.issue].filter(Boolean)
  return (
    <div className="flex flex-wrap items-center justify-between gap-2 rounded-xl border border-border bg-card/50 px-3 py-2 text-xs">
      <div className="flex flex-wrap items-center gap-1.5">
        <span className="text-[11px] font-medium text-muted-foreground">数据健康：</span>
        <Pill label="A股行情" value={d.cn.barsDate || '缺失'} ok={Boolean(d.cn.barsDate)} />
        <Pill label="A股指数" value={d.cn.indexDate || '缺失'} ok={Boolean(d.cn.indexDate && (!d.cn.barsDate || d.cn.indexDate >= d.cn.barsDate))} />
        <Pill label="A股筛选" value={d.cn.screenDate ? `${d.cn.screenDate} (${d.cn.hits})` : '缺失'} ok={d.cn.ok} />
        <Pill label="美股行情" value={d.us.barsDate || '缺失'} ok={Boolean(d.us.barsDate)} />
        <Pill label="美股筛选" value={d.us.screenDate ? `${d.us.screenDate} (${d.us.hits})` : '缺失'} ok={d.us.ok} />
      </div>
      <div className="flex items-center gap-2">
        {issues.length > 0 && <span className="text-[11px] font-medium text-rose-600 dark:text-rose-400">{issues.join(' · ')}</span>}
        <button
          type="button"
          onClick={() => void q.refetch()}
          disabled={q.isFetching}
          className="inline-flex items-center gap-1 rounded border border-border px-1.5 py-0.5 text-[10px] text-muted-foreground hover:bg-muted hover:text-foreground disabled:opacity-50"
          aria-label="刷新数据健康状态"
        >
          <RefreshCw size={10} className={q.isFetching ? 'animate-spin' : ''} /> 检查
        </button>
      </div>
    </div>
  )
}
