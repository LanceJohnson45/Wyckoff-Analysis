import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { Activity, RefreshCw, X } from 'lucide-react'
import { apiUrl } from '@/lib/api-url'
import { supabase } from '@/lib/supabase'
import { IntradayChart, type IntradayData } from '@/components/intraday-chart'

async function kplFetch<T>(path: `/api/kpl/${string}`): Promise<T> {
  const { data: { session } } = await supabase.auth.getSession()
  const resp = await fetch(apiUrl(path), {
    headers: session?.access_token ? { Authorization: `Bearer ${session.access_token}` } : {},
  })
  if (!resp.ok) throw new Error(`HTTP ${resp.status}`)
  return (await resp.json()) as T
}

export function StockIntradayButton({ symbol }: { symbol: string }) {
  const code = symbol.trim().toUpperCase().replace(/\.(SH|SZ|BJ)$/i, '')
  const isCn = /^\d{6}$/.test(code)
  const [open, setOpen] = useState(false)
  const status = useQuery({
    queryKey: ['kpl-status'],
    queryFn: () => kplFetch<{ tradingOpen: boolean }>('/api/kpl/status'),
    enabled: isCn,
    staleTime: 60_000,
  })
  const tradingOpen = status.data?.tradingOpen ?? false
  const intraday = useQuery({
    queryKey: ['kpl-stock-intra', code],
    queryFn: () => kplFetch<IntradayData>(`/api/kpl/stock-intraday?code=${code}`),
    enabled: isCn && open && tradingOpen,
    staleTime: 15_000,
  })

  if (!isCn) return null
  return (
    <div className="mt-2">
      <button
        type="button"
        disabled={!tradingOpen}
        onClick={() => setOpen((v) => !v)}
        title={tradingOpen ? '查看今日 A 股实时分时' : '仅 A 股开盘时段可用（09:25–11:35 / 13:00–15:05）'}
        className="inline-flex items-center gap-1.5 rounded-lg border border-border bg-background px-3 py-1.5 text-xs font-medium hover:bg-muted disabled:cursor-not-allowed disabled:opacity-50"
      >
        <Activity size={13} />
        {tradingOpen ? (open ? '收起分时' : '查看分时') : '查看分时（仅开盘可用）'}
      </button>
      {open && tradingOpen && (
        <div className="mt-2 rounded-xl border border-border bg-card/50 p-3">
          <div className="mb-2 flex items-center justify-between text-xs">
            <span className="font-semibold">{code} 实时分时</span>
            <div className="flex items-center gap-2">
              <button
                type="button"
                onClick={() => void intraday.refetch()}
                disabled={intraday.isFetching}
                className="inline-flex items-center gap-1 rounded border border-border px-2 py-0.5 hover:bg-muted"
              >
                <RefreshCw size={11} className={intraday.isFetching ? 'animate-spin' : ''} /> 刷新
              </button>
              <button type="button" onClick={() => setOpen(false)} className="text-muted-foreground hover:text-foreground">
                <X size={14} />
              </button>
            </div>
          </div>
          {intraday.data ? <IntradayChart data={intraday.data} height={160} showAvg /> : (
            <p className="py-6 text-center text-xs text-muted-foreground">
              {intraday.isError ? '分时加载失败，请重试' : '串行加载分时中...'}
            </p>
          )}
        </div>
      )}
    </div>
  )
}
