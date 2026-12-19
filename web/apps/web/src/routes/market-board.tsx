import { useEffect, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { Activity, RefreshCw } from 'lucide-react'
import { apiUrl } from '@/lib/api-url'
import { supabase } from '@/lib/supabase'
import { IntradayChart, type IntradayData } from '@/components/intraday-chart'

async function kplGet<T>(path: `/api/kpl/${string}`): Promise<T> {
  const { data: { session } } = await supabase.auth.getSession()
  const resp = await fetch(apiUrl(path), {
    headers: session?.access_token ? { Authorization: `Bearer ${session.access_token}` } : {},
  })
  if (!resp.ok) throw new Error(`HTTP ${resp.status}`)
  return (await resp.json()) as T
}

function RefreshBtn({ loading, onClick }: { loading: boolean; onClick: () => void }) {
  return (
    <button
      type="button"
      onClick={onClick}
      disabled={loading}
      className="inline-flex items-center gap-1 rounded border border-border px-2 py-1 text-[11px] text-muted-foreground hover:bg-muted hover:text-foreground disabled:opacity-50"
    >
      <RefreshCw size={11} className={loading ? 'animate-spin' : ''} /> 刷新
    </button>
  )
}

interface MoodData {
  up: number; down: number; limitUp: number; limitDown: number
  ratio: number; volumeWan: number; tradingOpen: boolean; fetchedAt: string
}
interface SectorItem {
  code: string; name: string; limitUpCount: number
  stocks: Array<{ code: string; name: string; boards: string; reason: string; sealAmount: number }>
}
interface WithdrawalItem { code: string; name: string; price: number; changePct: number; pullbackPct: number }
interface LhbItem { code: string; name: string; changePct: string; reason: string; buyAmount: number }

export function MarketBoardPage() {
  const [autoRefresh, setAutoRefresh] = useState(false)
  const [selectedDate, setSelectedDate] = useState('')
  const mood = useQuery({ queryKey: ['kpl-mood'], queryFn: () => kplGet<MoodData>('/api/kpl/mood'), staleTime: 15_000 })
  const sectors = useQuery({
    queryKey: ['kpl-sectors', selectedDate],
    queryFn: () => kplGet<{ date: string; sectors: SectorItem[] }>(`/api/kpl/sectors${selectedDate ? `?date=${selectedDate}` : ''}`),
    staleTime: 30_000,
  })
  const withdrawals = useQuery({
    queryKey: ['kpl-withdrawals'],
    queryFn: () => kplGet<{ date: string; items: WithdrawalItem[] }>('/api/kpl/withdrawals'),
    staleTime: 20_000,
    enabled: false,
  })
  const lhb = useQuery({
    queryKey: ['kpl-lhb', selectedDate],
    queryFn: () => kplGet<{ date: string; items: LhbItem[] }>(`/api/kpl/longhubang${selectedDate ? `?date=${selectedDate}` : ''}`),
    staleTime: 60_000,
    enabled: false,
  })

  const topSectors = (sectors.data?.sectors ?? []).slice(0, 6)
  const [sectorRefreshTick, setSectorRefreshTick] = useState(0)
  useEffect(() => {
    if (!autoRefresh) return
    const timer = setInterval(() => {
      void mood.refetch()
      setSectorRefreshTick((t) => t + 1)
    }, 15_000)
    return () => clearInterval(timer)
  }, [autoRefresh, mood])

  return (
    <div className="h-full overflow-auto p-4 sm:p-6 space-y-5">
      <header className="flex flex-wrap items-center justify-between gap-3 border-b border-border pb-3">
        <div className="flex items-center gap-3">
          <span className="flex h-9 w-9 items-center justify-center rounded-lg bg-primary/10 text-primary">
            <Activity size={18} />
          </span>
          <div>
            <h1 className="text-xl font-semibold tracking-tight">A 股行情看板 &amp; 板块分时</h1>
            <p className="text-xs text-muted-foreground">
              后端强制串行队列 + 最小 900ms 间隔 + 缓存控频；回撤榜与龙虎榜按需手动刷新，保护上游稳定。
            </p>
          </div>
        </div>
        <div className="flex flex-wrap items-center gap-2 text-xs">
          <input
            type="date"
            value={selectedDate}
            onChange={(e) => setSelectedDate(e.target.value)}
            className="rounded border border-border bg-background px-2 py-1 text-xs"
            aria-label="历史日期"
          />
          <button
            type="button"
            onClick={() => setAutoRefresh((v) => !v)}
            className={`rounded border px-2.5 py-1 font-medium ${autoRefresh ? 'border-emerald-500/40 bg-emerald-500/10 text-emerald-700 dark:text-emerald-300' : 'border-border text-muted-foreground hover:bg-muted'}`}
          >
            {autoRefresh ? '● 板块分时 15s 自动刷新中' : '开启 15s 自动刷新'}
          </button>
        </div>
      </header>

      <section className="rounded-xl border border-border bg-card/40 p-4">
        <div className="mb-3 flex items-center justify-between">
          <h2 className="text-sm font-semibold">市场情绪温度计</h2>
          <RefreshBtn loading={mood.isFetching} onClick={() => void mood.refetch()} />
        </div>
        {mood.data ? (
          <div className="grid grid-cols-2 gap-3 sm:grid-cols-5 text-xs tabular-nums">
            <div className="rounded-lg bg-muted/40 p-3"><div className="text-muted-foreground">上涨家数</div><div className="mt-1 text-lg font-semibold text-red-600">{mood.data.up}</div></div>
            <div className="rounded-lg bg-muted/40 p-3"><div className="text-muted-foreground">下跌家数</div><div className="mt-1 text-lg font-semibold text-emerald-600">{mood.data.down}</div></div>
            <div className="rounded-lg bg-muted/40 p-3"><div className="text-muted-foreground">涨停 / 跌停</div><div className="mt-1 text-lg font-semibold">{mood.data.limitUp} / {mood.data.limitDown}</div></div>
            <div className="rounded-lg bg-muted/40 p-3"><div className="text-muted-foreground">涨跌比</div><div className="mt-1 text-lg font-semibold">{mood.data.ratio}</div></div>
            <div className="rounded-lg bg-muted/40 p-3"><div className="text-muted-foreground">交易状态</div><div className="mt-1 text-sm font-semibold">{mood.data.tradingOpen ? '盘中交易' : '非开盘时段'}</div></div>
          </div>
        ) : <p className="text-xs text-muted-foreground">{mood.isLoading ? '加载中...' : '点击刷新获取市场情绪'}</p>}
      </section>

      <section className="space-y-3">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <h2 className="text-sm font-semibold">热门涨停板块分时（Top 6 · 串行加载）</h2>
          <div className="flex gap-2">
            <RefreshBtn loading={sectors.isFetching} onClick={() => void sectors.refetch()} />
            <button type="button" onClick={() => setSectorRefreshTick((t) => t + 1)} className="inline-flex items-center gap-1 rounded border border-border px-2 py-1 text-[11px] hover:bg-muted">
              <RefreshCw size={11} /> 刷新全部分时
            </button>
          </div>
        </div>
        <div className="grid gap-3 md:grid-cols-2 xl:grid-cols-3">
          {topSectors.map((sec) => (
            <SectorIntradayCard key={sec.code} sector={sec} day={selectedDate || sectors.data?.date || ''} tick={sectorRefreshTick} />
          ))}
        </div>
      </section>

      <div className="grid gap-4 lg:grid-cols-2">
        <section className="rounded-xl border border-border bg-card/40 p-4">
          <div className="mb-3 flex items-center justify-between">
            <h2 className="text-sm font-semibold">大幅回撤预警榜</h2>
            <RefreshBtn loading={withdrawals.isFetching} onClick={() => void withdrawals.refetch()} />
          </div>
          {withdrawals.data?.items.length ? (
            <ul className="divide-y divide-border/50 text-xs tabular-nums">
              {withdrawals.data.items.slice(0, 12).map((w) => (
                <li key={w.code} className="flex items-center justify-between py-1.5">
                  <a href={`/analysis?symbol=${w.code}`} className="font-medium hover:underline">{w.code} {w.name}</a>
                  <span className="text-emerald-600">涨跌 {w.changePct.toFixed(1)}% · 回撤 {w.pullbackPct.toFixed(1)}%</span>
                </li>
              ))}
            </ul>
          ) : <p className="text-xs text-muted-foreground">为避免高频请求，点击右上角「刷新」按需加载。</p>}
        </section>

        <section className="rounded-xl border border-border bg-card/40 p-4">
          <div className="mb-3 flex items-center justify-between">
            <h2 className="text-sm font-semibold">龙虎榜 Top 15</h2>
            <RefreshBtn loading={lhb.isFetching} onClick={() => void lhb.refetch()} />
          </div>
          {lhb.data?.items.length ? (
            <ul className="divide-y divide-border/50 text-xs tabular-nums">
              {lhb.data.items.slice(0, 12).map((item) => (
                <li key={item.code} className="flex items-center justify-between gap-2 py-1.5">
                  <a href={`/analysis?symbol=${item.code}`} className="shrink-0 font-medium hover:underline">{item.code} {item.name}</a>
                  <span className="truncate text-muted-foreground">{item.reason}</span>
                  <span className="shrink-0 font-medium">{item.changePct}</span>
                </li>
              ))}
            </ul>
          ) : <p className="text-xs text-muted-foreground">为避免高频请求，点击右上角「刷新」按需加载。</p>}
        </section>
      </div>
    </div>
  )
}

function SectorIntradayCard({ sector, day, tick }: { sector: SectorItem; day: string; tick: number }) {
  const q = useQuery({
    queryKey: ['kpl-sec-intra', sector.code, day, tick],
    queryFn: () => kplGet<IntradayData>(`/api/kpl/sector-intraday?code=${encodeURIComponent(sector.code)}${day ? `&date=${day}` : ''}`),
    staleTime: 15_000,
  })
  return (
    <div className="rounded-xl border border-border bg-card/40 p-3 space-y-2">
      <div className="flex items-center justify-between gap-2">
        <div className="min-w-0">
          <span className="font-semibold text-sm">{sector.name}</span>
          <span className="ml-2 rounded bg-red-500/10 px-1.5 py-0.5 text-[11px] font-medium text-red-600">
            {sector.limitUpCount} 涨停
          </span>
        </div>
        <RefreshBtn loading={q.isFetching} onClick={() => void q.refetch()} />
      </div>
      {q.data ? <IntradayChart data={q.data} height={110} showAvg={false} /> : <p className="py-6 text-center text-xs text-muted-foreground">{q.isLoading ? '串行加载中...' : '暂无数据'}</p>}
      {sector.stocks.length > 0 && (
        <div className="flex flex-wrap gap-1 pt-1 text-[11px]">
          {sector.stocks.slice(0, 4).map((s) => (
            <a key={s.code} href={`/analysis?symbol=${s.code}`} className="rounded bg-muted px-1.5 py-0.5 hover:underline">
              {s.name}
            </a>
          ))}
        </div>
      )}
    </div>
  )
}
