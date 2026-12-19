import { useEffect, useState } from 'react'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { Layers, RefreshCw } from 'lucide-react'
import { apiUrl } from '@/lib/api-url'
import { supabase } from '@/lib/supabase'
import { DepthInsightPanel } from '@/components/depth-insight-panel'

interface NewHighPoint { date: string; total: number; added: number }
interface LadderStock { code: string; name: string; tips: string }
interface FullLadderData {
  mode: 'intraday' | 'post_market'
  date: string
  marketLadder: Array<{ tip: string; stocks: LadderStock[] }>
  sectorLadder: Array<{
    code: string
    name: string
    count: number
    reason: string
    groups: Array<{ type: string; stocks: LadderStock[] }>
  }>
  fetchedAt: string
  cached?: boolean
}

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

function tipLabel(tip: string): string {
  if (tip === '0') return '高度 / 连板'
  if (tip === '1') return '首板'
  const n = Number(tip)
  return Number.isFinite(n) && n > 1 ? `${n}板` : `梯队 ${tip || '-'}`
}

function NewHighChart({ items }: { items: NewHighPoint[] }) {
  if (items.length < 2) return <p className="py-6 text-center text-xs text-muted-foreground">暂无百日新高数据</p>
  const maxTotal = Math.max(...items.map((d) => d.total), 1)
  const maxAdded = Math.max(...items.map((d) => d.added), 1)
  const w = 640
  const h = 150
  const toX = (i: number) => (i / Math.max(items.length - 1, 1)) * w
  const toY = (v: number) => h - 18 - (v / maxTotal) * (h - 28)
  const line = items.map((d, i) => `${i === 0 ? 'M' : 'L'}${toX(i).toFixed(1)},${toY(d.total).toFixed(1)}`).join(' ')
  const latest = items[items.length - 1]
  const first = items[0]
  if (!latest || !first) return null
  return (
    <div className="space-y-1.5">
      <div className="flex flex-wrap items-center justify-between gap-2 text-xs tabular-nums">
        <div className="flex items-center gap-3">
          <span>最新总数 <strong className="text-red-600">{latest.total}</strong></span>
          <span>当日新增 <strong className="text-amber-600">{latest.added}</strong></span>
        </div>
        <span className="text-[10px] text-muted-foreground">红线=百日新高总数 · 橙柱=当日新增（近 {items.length} 交易日）</span>
      </div>
      <svg viewBox={`0 0 ${w} ${h}`} className="h-40 w-full rounded-lg bg-muted/30">
        {items.map((d, i) => {
          const bw = Math.max(w / items.length - 1.5, 2)
          const bh = (d.added / maxAdded) * (h * 0.42)
          return (
            <rect
              key={d.date}
              x={toX(i) - bw / 2}
              y={h - 14 - bh}
              width={bw}
              height={Math.max(bh, 1)}
              fill="#f59e0b"
              fillOpacity="0.45"
            >
              <title>{`${d.date} 总数:${d.total} 新增:${d.added}`}</title>
            </rect>
          )
        })}
        <path d={line} fill="none" stroke="#dc2626" strokeWidth="1.8" />
      </svg>
      <div className="flex justify-between text-[10px] tabular-nums text-muted-foreground">
        <span>{first.date}</span>
        <span>{latest.date}</span>
      </div>
    </div>
  )
}

export function KplDashboardPage() {
  const [selectedDate, setSelectedDate] = useState('')
  const [activeSector, setActiveSector] = useState('')
  const [autoRefresh, setAutoRefresh] = useState(false)
  const [nhLoading, setNhLoading] = useState(false)
  const [ldLoading, setLdLoading] = useState(false)
  const queryClient = useQueryClient()

  const nhKey = ['kpl-new-high', 60] as const
  const ldKey = ['kpl-full-ladder', selectedDate] as const
  const ldBase = `/api/kpl/ladder${selectedDate ? `?date=${selectedDate}` : ''}` as const

  const newHigh = useQuery({
    queryKey: nhKey,
    queryFn: () => kplGet<{ items: NewHighPoint[]; fetchedAt: string; cached?: boolean }>('/api/kpl/new-high?days=60'),
    staleTime: 10 * 60_000,
    gcTime: 30 * 60_000,
  })
  const ladder = useQuery({
    queryKey: ldKey,
    queryFn: () => kplGet<FullLadderData>(ldBase),
    staleTime: 10 * 60_000,
    gcTime: 30 * 60_000,
  })

  useEffect(() => {
    if (!autoRefresh) return
    const timer = setInterval(() => {
      void ladder.refetch()
    }, 15_000)
    return () => clearInterval(timer)
  }, [autoRefresh, ladder])

  const refreshNewHigh = async () => {
    setNhLoading(true)
    try {
      const fresh = await kplGet<{ items: NewHighPoint[]; fetchedAt: string; cached?: boolean }>('/api/kpl/new-high?days=60&refresh=1')
      queryClient.setQueryData(nhKey, { ...fresh, cached: false })
    } finally {
      setNhLoading(false)
    }
  }

  const refreshLadder = async () => {
    setLdLoading(true)
    try {
      const fresh = await kplGet<FullLadderData>(`${ldBase}${ldBase.includes('?') ? '&' : '?'}refresh=1`)
      queryClient.setQueryData(ldKey, { ...fresh, cached: false })
    } finally {
      setLdLoading(false)
    }
  }

  const sectors = ladder.data?.sectorLadder ?? []
  const currentSector = sectors.find((s) => s.code === activeSector) ?? sectors[0]

  return (
    <div className="h-full overflow-auto p-4 sm:p-6 space-y-5">
      <header className="flex flex-wrap items-center justify-between gap-3 border-b border-border pb-3">
        <div className="flex items-center gap-3">
          <span className="flex h-9 w-9 items-center justify-center rounded-lg bg-primary/10 text-primary"><Layers size={18} /></span>
          <div>
            <h1 className="text-xl font-semibold tracking-tight">A 股题材主线深度透视看板</h1>
            <p className="text-xs text-muted-foreground">盘中实时 / 盘后复盘双模式（留空日期自动切换）；所有请求串行限流（≥900ms）+ 缓存优先。</p>
          </div>
        </div>
        <div className="flex flex-wrap items-center gap-2 text-xs">
          <input
            type="date"
            value={selectedDate}
            onChange={(e) => { setSelectedDate(e.target.value); setActiveSector('') }}
            className="rounded border border-border bg-background px-2 py-1 text-xs"
            aria-label="历史日期"
          />
          <button
            type="button"
            onClick={() => setAutoRefresh((v) => !v)}
            className={`rounded border px-2.5 py-1 font-medium ${autoRefresh ? 'border-emerald-500/40 bg-emerald-500/10 text-emerald-700 dark:text-emerald-300' : 'border-border text-muted-foreground hover:bg-muted'}`}
          >
            {autoRefresh ? '● 15s 自动刷新中' : '开启 15s 自动刷新'}
          </button>
        </div>
      </header>

      <DepthInsightPanel day={selectedDate} />

      <section className="rounded-xl border border-border bg-card/40 p-4 space-y-3">
        <div className="flex items-center justify-between">
          <div className="flex items-center gap-2">
            <h2 className="text-sm font-semibold">全市场百日新高趋势</h2>
            {newHigh.data && <span className="text-[10px] text-muted-foreground">({newHigh.data.cached ? '缓存' : '最新'})</span>}
          </div>
          <RefreshBtn loading={newHigh.isFetching || nhLoading} onClick={() => void refreshNewHigh()} />
        </div>
        {newHigh.data ? <NewHighChart items={newHigh.data.items} /> : <p className="text-xs text-muted-foreground">{newHigh.isLoading ? '加载中...' : '暂无数据'}</p>}
      </section>

      <section className="rounded-xl border border-border bg-card/40 p-4 space-y-3">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="flex items-center gap-2">
            <h2 className="text-sm font-semibold">全市场连板梯队</h2>
            {ladder.data && (
              <span className="text-[10px] text-muted-foreground">
                {ladder.data.mode === 'intraday' ? '盘中实时' : '盘后复盘'} · {ladder.data.date || '最新'} ({ladder.data.cached ? '缓存' : '最新'})
              </span>
            )}
          </div>
          <RefreshBtn loading={ladder.isFetching || ldLoading} onClick={() => void refreshLadder()} />
        </div>
        {ladder.data?.marketLadder.length ? (
          <div className="grid gap-3 md:grid-cols-2">
            {ladder.data.marketLadder.map((g) => (
              <div key={g.tip} className="rounded-lg bg-muted/30 p-3 text-xs space-y-2">
                <div className="flex items-center justify-between font-semibold">
                  <span>{tipLabel(g.tip)}</span>
                  <span className="text-muted-foreground">{g.stocks.length} 只</span>
                </div>
                <div className="flex flex-wrap gap-1.5">
                  {g.stocks.map((s) => (
                    <a
                      key={s.code}
                      href={`/analysis?symbol=${s.code}`}
                      className="rounded border border-border/60 bg-background px-1.5 py-0.5 hover:border-primary"
                    >
                      {s.name}
                      {s.tips && <span className="ml-1 text-[10px] text-red-600">{s.tips}</span>}
                    </a>
                  ))}
                </div>
              </div>
            ))}
          </div>
        ) : <p className="text-xs text-muted-foreground">{ladder.isLoading ? '串行加载中...' : '暂无连板梯队数据'}</p>}
      </section>

      <section className="rounded-xl border border-border bg-card/40 p-4 space-y-3">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <h2 className="text-sm font-semibold">板块-个股涨停映射（{sectors.length} 个板块）</h2>
          {sectors.length > 0 && (
            <select
              value={currentSector?.code ?? ''}
              onChange={(e) => setActiveSector(e.target.value)}
              className="rounded border border-border bg-background px-2 py-1 text-xs"
              aria-label="选择板块"
            >
              {sectors.map((s) => (
                <option key={s.code} value={s.code}>{s.name}（{s.count} 只）</option>
              ))}
            </select>
          )}
        </div>
        {currentSector ? (
          <div className="space-y-3">
            <div className="flex flex-wrap gap-1.5">
              {sectors.map((s) => (
                <button
                  key={s.code}
                  type="button"
                  onClick={() => setActiveSector(s.code)}
                  className={`rounded-full border px-2.5 py-0.5 text-[11px] ${
                    s.code === currentSector.code
                      ? 'border-primary bg-primary/10 font-medium text-primary'
                      : 'border-border text-muted-foreground hover:bg-muted'
                  }`}
                >
                  {s.name} {s.count}
                </button>
              ))}
            </div>
            <div className="rounded-lg bg-muted/30 p-3 space-y-2 text-xs">
              <div className="flex items-center justify-between">
                <span className="font-semibold">{currentSector.name} · {currentSector.count} 只涨停</span>
                {currentSector.reason && <span className="text-[11px] text-muted-foreground">{currentSector.reason}</span>}
              </div>
              {currentSector.groups.map((g) => (
                <div key={g.type} className="space-y-1">
                  <div className="text-[11px] font-medium text-muted-foreground">{tipLabel(g.type)}（{g.stocks.length}）</div>
                  <div className="flex flex-wrap gap-1.5">
                    {g.stocks.map((s) => (
                      <a
                        key={s.code}
                        href={`/analysis?symbol=${s.code}`}
                        className="rounded border border-border/60 bg-background px-2 py-0.5 hover:border-primary"
                      >
                        {s.code} {s.name}
                        {s.tips && <span className="ml-1 text-[10px] text-red-600">{s.tips}</span>}
                      </a>
                    ))}
                  </div>
                </div>
              ))}
            </div>
          </div>
        ) : <p className="text-xs text-muted-foreground">{ladder.isLoading ? '加载中...' : '暂无板块映射数据'}</p>}
      </section>
    </div>
  )
}
