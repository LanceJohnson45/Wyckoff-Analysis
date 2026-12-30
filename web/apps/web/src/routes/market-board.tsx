import { useEffect, useMemo, useRef, useState } from 'react'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { Activity, ChevronDown, ChevronRight, RefreshCw } from 'lucide-react'
import { apiUrl } from '@/lib/api-url'
import { supabase } from '@/lib/supabase'
import { IntradayChart, type IntradayData } from '@/components/intraday-chart'
import { DepthInsightPanel } from '@/components/depth-insight-panel'
import { LiveZtPoolCard, type LiveZtPoolData } from '@/features/market-board/live-zt-pool-card'
import { WaterLevelCard, type CnWaterLevelData } from '@/features/market-board/water-level-card'
import { AnomalyMonitorCard, type CnAnomalyMonitorData } from '@/features/market-board/anomaly-monitor-card'
import { ThemeRotationCard, type CnThemeRotationData } from '@/features/market-board/theme-rotation-card'
import { BroadEtfCard, type BroadEtfFlowData } from '@/features/market-board/broad-etf-card'
import { ValueScreenCard, type CnValueScreenResult } from '@/features/market-board/value-screen-card'

interface NewHighPoint { date: string; total: number; added: number }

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
interface SectorStock { code: string; name: string; boards: string; reason: string; sealAmount: number }
interface SectorItem { code: string; name: string; limitUpCount: number; stocks: SectorStock[] }
interface SectorIntradayData extends IntradayData { fetchedAt?: string; cached?: boolean }
interface WithdrawalItem { code: string; name: string; price: number; changePct: number; pullbackPct: number }
interface LhbItem { code: string; name: string; changePct: string; reason: string; buyAmount: number }

const INDEXES = [
  { code: 'SH000001', label: '上证指数' },
  { code: 'SZ399001', label: '深证成指' },
  { code: 'SZ399006', label: '创业板指' },
] as const

function fmtYi(amount: number): string {
  if (!Number.isFinite(amount) || amount <= 0) return '-'
  return amount >= 1e8 ? `${(amount / 1e8).toFixed(2)}亿` : `${(amount / 1e4).toFixed(0)}万`
}

export function MarketBoardPage() {
  const [autoRefresh, setAutoRefresh] = useState(false)
  const [selectedDate, setSelectedDate] = useState('')
  const [refreshTick, setRefreshTick] = useState(0)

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
  })
  const lhb = useQuery({
    queryKey: ['kpl-lhb', selectedDate],
    queryFn: () => kplGet<{ date: string; items: LhbItem[] }>(`/api/kpl/longhubang${selectedDate ? `?date=${selectedDate}` : ''}`),
    staleTime: 60_000,
    enabled: false,
  })
  const queryClient = useQueryClient()
  const newHighKey = ['kpl-new-high', 60] as const
  const newHigh = useQuery({
    queryKey: newHighKey,
    queryFn: () => kplGet<{ items: NewHighPoint[]; fetchedAt: string; cached?: boolean }>('/api/kpl/new-high?days=60'),
    staleTime: 10 * 60_000,
    gcTime: 30 * 60_000,
  })
  const [nhLoading, setNhLoading] = useState(false)
  const refreshNewHigh = async () => {
    setNhLoading(true)
    try {
      const fresh = await kplGet<{ items: NewHighPoint[]; fetchedAt: string; cached?: boolean }>('/api/kpl/new-high?days=60&refresh=1')
      queryClient.setQueryData(newHighKey, { ...fresh, cached: false })
    } finally {
      setNhLoading(false)
    }
  }

  const liveZtKey = ['em-live-zt', selectedDate] as const
  const liveZt = useQuery({
    queryKey: liveZtKey,
    queryFn: () => kplGet<LiveZtPoolData>(`/api/kpl/live-zt-pool${selectedDate ? `?date=${selectedDate}` : ''}`),
    staleTime: 15_000,
  })
  const waterKey = ['cn-water-level'] as const
  const water = useQuery({
    queryKey: waterKey,
    queryFn: () => kplGet<CnWaterLevelData>('/api/kpl/water-level'),
    staleTime: 10 * 60_000,
  })
  const anomalyKey = ['cn-anomaly-monitor'] as const
  const anomaly = useQuery({
    queryKey: anomalyKey,
    queryFn: () => kplGet<CnAnomalyMonitorData>('/api/kpl/anomaly-monitor'),
    staleTime: 30_000,
  })
  const rotationKey = ['cn-theme-rotation'] as const
  const rotation = useQuery({
    queryKey: rotationKey,
    queryFn: () => kplGet<CnThemeRotationData>('/api/kpl/theme-rotation'),
    staleTime: 60_000,
  })
  const broadEtfKey = ['cn-broad-etf-flow'] as const
  const broadEtf = useQuery({
    queryKey: broadEtfKey,
    queryFn: () => kplGet<BroadEtfFlowData>('/api/kpl/broad-etf-flow'),
    staleTime: 10 * 60_000,
  })
  const valueKey = ['cn-value-screen'] as const
  const valueScreen = useQuery({
    queryKey: valueKey,
    queryFn: () => kplGet<CnValueScreenResult>('/api/kpl/value-screen'),
    enabled: false,
    staleTime: 30 * 60_000,
  })
  const [ztLoading, setZtLoading] = useState(false)
  const refreshLiveZt = async () => {
    setZtLoading(true)
    try {
      const fresh = await kplGet<LiveZtPoolData>(`/api/kpl/live-zt-pool?refresh=1${selectedDate ? `&date=${selectedDate}` : ''}`)
      queryClient.setQueryData(liveZtKey, { ...fresh, cached: false })
    } finally {
      setZtLoading(false)
    }
  }

  useEffect(() => {
    if (!autoRefresh) return
    const timer = setInterval(() => {
      void mood.refetch()
      void liveZt.refetch()
      setRefreshTick((t) => t + 1)
    }, 15_000)
    return () => clearInterval(timer)
  }, [autoRefresh, mood, liveZt])

  const allSectors = sectors.data?.sectors ?? []
  // Only pass an explicitly selected historical date; never let yesterday's review date force live charts into historical mode.
  const effDay = selectedDate
  const sectorDate = sectors.data?.date || ''

  const { ladder, bullTop10 } = useMemo(() => {
    const seen = new Map<string, SectorStock & { sector: string }>()
    for (const sec of allSectors) {
      for (const s of sec.stocks) {
        if (!seen.has(s.code)) seen.set(s.code, { ...s, sector: sec.name })
      }
    }
    const list = [...seen.values()]
    const bull = [...list].sort((a, b) => b.sealAmount - a.sealAmount).slice(0, 10)
    const groups = new Map<string, Array<SectorStock & { sector: string }>>()
    for (const item of list) {
      const b = item.boards.trim() || '首板'
      const bucket = /[4-9]|\d{2}/.test(b) ? '4板+' : /3/.test(b) ? '3板' : /2/.test(b) ? '2板' : '首板'
      const arr = groups.get(bucket) ?? []
      arr.push(item)
      groups.set(bucket, arr)
    }
    return { ladder: ['4板+', '3板', '2板', '首板'].map((k) => [k, groups.get(k) ?? []] as const), bullTop10: bull }
  }, [allSectors])

  const bearTop10 = useMemo(
    () => [...(withdrawals.data?.items ?? [])].sort((a, b) => a.changePct - b.changePct).slice(0, 10),
    [withdrawals.data],
  )

  return (
    <div className="h-full overflow-auto p-4 sm:p-6 space-y-5">
      <header className="flex flex-wrap items-center justify-between gap-3 border-b border-border pb-3">
        <div className="flex items-center gap-3">
          <span className="flex h-9 w-9 items-center justify-center rounded-lg bg-primary/10 text-primary"><Activity size={18} /></span>
          <div>
            <h1 className="text-xl font-semibold tracking-tight">A 股行情看板 &amp; 板块分时</h1>
            <p className="text-xs text-muted-foreground">后端全局串行队列（≥900ms 间隔 + 独立缓存）；各模块支持独立手动刷新。</p>
          </div>
        </div>
        <div className="flex flex-wrap items-center gap-2 text-xs">
          <input type="date" value={selectedDate} onChange={(e) => setSelectedDate(e.target.value)} className="rounded border border-border bg-background px-2 py-1 text-xs" aria-label="历史日期" />
          <button
            type="button"
            onClick={() => setAutoRefresh((v) => !v)}
            className={`rounded border px-2.5 py-1 font-medium ${autoRefresh ? 'border-emerald-500/40 bg-emerald-500/10 text-emerald-700 dark:text-emerald-300' : 'border-border text-muted-foreground hover:bg-muted'}`}
          >
            {autoRefresh ? '● 分时 15s 自动刷新中' : '开启 15s 自动刷新'}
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

      <DepthInsightPanel day={effDay} />

      <NewHighTrendCard items={newHigh.data?.items} cached={newHigh.data?.cached} loading={newHigh.isFetching || nhLoading} onRefresh={() => void refreshNewHigh()} />

      <section className="space-y-3">
        <div className="flex items-center justify-between">
          <h2 className="text-sm font-semibold">大盘指数分时（上证 / 深成 / 创业板）</h2>
          <RefreshBtn loading={false} onClick={() => setRefreshTick((t) => t + 1)} />
        </div>
        <div className="grid gap-3 md:grid-cols-3">
          {INDEXES.map((idx) => (
            <IndexIntradayCard key={idx.code} code={idx.code} label={idx.label} day={effDay} tick={refreshTick} />
          ))}
        </div>
      </section>

      <div className="grid gap-4 lg:grid-cols-2">
        <section className="rounded-xl border border-border bg-card/40 p-4">
          <div className="mb-3 flex items-center justify-between">
            <h2 className="text-sm font-semibold">多头风向标 Top 10（按涨停封单额）</h2>
            <RefreshBtn loading={sectors.isFetching} onClick={() => void sectors.refetch()} />
          </div>
          {bullTop10.length ? (
            <ul className="divide-y divide-border/50 text-xs tabular-nums">
              {bullTop10.map((s) => (
                <li key={s.code} className="flex items-center justify-between gap-2 py-1.5">
                  <a href={`/analysis?symbol=${s.code}`} className="shrink-0 font-medium hover:underline">{s.code} {s.name}</a>
                  <span className="truncate text-muted-foreground">{s.sector} · {s.boards || '首板'}</span>
                  <span className="shrink-0 font-medium text-red-600">{fmtYi(s.sealAmount)}</span>
                </li>
              ))}
            </ul>
          ) : <p className="text-xs text-muted-foreground">暂无数据</p>}
        </section>

        <section className="rounded-xl border border-border bg-card/40 p-4">
          <div className="mb-3 flex items-center justify-between">
            <h2 className="text-sm font-semibold">空头风向标 Top 10（大幅回撤/领跌）</h2>
            <RefreshBtn loading={withdrawals.isFetching} onClick={() => void withdrawals.refetch()} />
          </div>
          {bearTop10.length ? (
            <ul className="divide-y divide-border/50 text-xs tabular-nums">
              {bearTop10.map((w) => (
                <li key={w.code} className="flex items-center justify-between gap-2 py-1.5">
                  <a href={`/analysis?symbol=${w.code}`} className="shrink-0 font-medium hover:underline">{w.code} {w.name}</a>
                  <span className="text-muted-foreground">回撤 {w.pullbackPct.toFixed(1)}%</span>
                  <span className="shrink-0 font-medium text-emerald-600">{w.changePct.toFixed(1)}%</span>
                </li>
              ))}
            </ul>
          ) : <p className="text-xs text-muted-foreground">点击右上角「刷新」加载</p>}
        </section>
      </div>

      <section className="rounded-xl border border-border bg-card/40 p-4">
        <div className="mb-3 flex items-center justify-between">
          <h2 className="text-sm font-semibold">连板梯队（复用涨停板块数据 · 零额外请求）</h2>
          <RefreshBtn loading={sectors.isFetching} onClick={() => void sectors.refetch()} />
        </div>
        <div className="grid gap-3 md:grid-cols-2 xl:grid-cols-4">
          {ladder.map(([bucket, items]) => (
            <div key={bucket} className="rounded-lg bg-muted/30 p-3 text-xs">
              <div className="mb-2 flex items-center justify-between font-semibold">
                <span>{bucket}</span>
                <span className="text-muted-foreground">{items.length} 只</span>
              </div>
              <div className="flex flex-wrap gap-1.5">
                {items.slice(0, 12).map((s) => (
                  <a key={s.code} href={`/analysis?symbol=${s.code}`} className="rounded bg-background px-1.5 py-0.5 border border-border/60 hover:border-primary">
                    {s.name}
                  </a>
                ))}
                {!items.length && <span className="text-muted-foreground">无</span>}
              </div>
            </div>
          ))}
        </div>
      </section>

      <WaterLevelCard
        data={water.data}
        loading={water.isFetching}
        onRefresh={() => void kplGet<CnWaterLevelData>('/api/kpl/water-level?refresh=1').then((d) => queryClient.setQueryData(waterKey, d))}
      />

      <BroadEtfCard
        data={broadEtf.data}
        loading={broadEtf.isFetching}
        onRefresh={() => void kplGet<BroadEtfFlowData>('/api/kpl/broad-etf-flow?refresh=1').then((d) => queryClient.setQueryData(broadEtfKey, d))}
      />

      <ThemeRotationCard
        data={rotation.data}
        loading={rotation.isFetching}
        onRefresh={() => void kplGet<CnThemeRotationData>('/api/kpl/theme-rotation?refresh=1').then((d) => queryClient.setQueryData(rotationKey, d))}
      />

      <LiveZtPoolCard data={liveZt.data} loading={liveZt.isFetching || ztLoading} onRefresh={() => void refreshLiveZt()} />

      <AnomalyMonitorCard
        data={anomaly.data}
        loading={anomaly.isFetching}
        onRefresh={() => void kplGet<CnAnomalyMonitorData>('/api/kpl/anomaly-monitor?refresh=1').then((d) => queryClient.setQueryData(anomalyKey, d))}
      />

      <ValueScreenCard
        data={valueScreen.data}
        loading={valueScreen.isFetching}
        onRun={() => void kplGet<CnValueScreenResult>('/api/kpl/value-screen?refresh=1').then((d) => queryClient.setQueryData(valueKey, d))}
      />

      <section className="space-y-3">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <h2 className="text-sm font-semibold">全部涨停板块（{allSectors.length} 个{sectorDate ? ` · 复盘日 ${sectorDate}` : ''} · 点击加载并展开分时）</h2>
          <RefreshBtn loading={sectors.isFetching} onClick={() => void sectors.refetch()} />
        </div>
        <div className="grid gap-3 md:grid-cols-2 xl:grid-cols-3">
          {allSectors.map((sec) => (
            <SectorIntradayCard key={sec.code} sector={sec} sectorDate={sectorDate} day={effDay} tick={autoRefresh ? refreshTick : 0} />
          ))}
        </div>
      </section>

      <section className="rounded-xl border border-border bg-card/40 p-4">
        <div className="mb-3 flex items-center justify-between">
          <h2 className="text-sm font-semibold">龙虎榜 Top 15</h2>
          <RefreshBtn loading={lhb.isFetching} onClick={() => void lhb.refetch()} />
        </div>
        {lhb.data?.items.length ? (
          <ul className="divide-y divide-border/50 text-xs tabular-nums">
            {lhb.data.items.slice(0, 15).map((item) => (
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
  )
}

function NewHighTrendCard({
  items,
  cached,
  loading,
  onRefresh,
}: {
  items?: NewHighPoint[]
  cached?: boolean
  loading: boolean
  onRefresh: () => void
}) {
  const list = items ?? []
  const latest = list[list.length - 1]
  const first = list[0]
  const maxTotal = Math.max(...list.map((d) => d.total), 1)
  const maxAdded = Math.max(...list.map((d) => d.added), 1)
  const w = 640
  const h = 150
  const toX = (i: number) => (i / Math.max(list.length - 1, 1)) * w
  const toY = (v: number) => h - 18 - (v / maxTotal) * (h - 28)
  const line = list.map((d, i) => `${i === 0 ? 'M' : 'L'}${toX(i).toFixed(1)},${toY(d.total).toFixed(1)}`).join(' ')
  return (
    <section className="rounded-xl border border-border bg-card/40 p-4 space-y-3">
      <div className="flex items-center justify-between">
        <div className="flex items-center gap-2">
          <h2 className="text-sm font-semibold">全市场百日新高趋势</h2>
          {items && <span className="text-[10px] text-muted-foreground">({cached ? '缓存' : '最新'})</span>}
        </div>
        <RefreshBtn loading={loading} onClick={onRefresh} />
      </div>
      {latest && first && list.length >= 2 ? (
        <div className="space-y-1.5">
          <div className="flex flex-wrap items-center justify-between gap-2 text-xs tabular-nums">
            <div className="flex items-center gap-3">
              <span>最新总数 <strong className="text-red-600">{latest.total}</strong></span>
              <span>当日新增 <strong className="text-amber-600">{latest.added}</strong></span>
            </div>
            <span className="text-[10px] text-muted-foreground">红线=百日新高总数 · 橙柱=当日新增（近 {list.length} 交易日）</span>
          </div>
          <svg viewBox={`0 0 ${w} ${h}`} className="h-40 w-full rounded-lg bg-muted/30">
            {list.map((d, i) => {
              const bw = Math.max(w / list.length - 1.5, 2)
              const bh = (d.added / maxAdded) * (h * 0.42)
              return (
                <rect key={d.date} x={toX(i) - bw / 2} y={h - 14 - bh} width={bw} height={Math.max(bh, 1)} fill="#f59e0b" fillOpacity="0.45">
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
      ) : (
        <p className="text-xs text-muted-foreground">{loading ? '加载中...' : '暂无百日新高数据'}</p>
      )}
    </section>
  )
}

function IndexIntradayCard({ code, label, day, tick }: { code: string; label: string; day: string; tick: number }) {
  const q = useQuery({
    queryKey: ['kpl-idx-intra', code, day, tick],
    queryFn: () => kplGet<IntradayData>(`/api/kpl/index-intraday?code=${code}${day ? `&date=${day}` : ''}`),
    staleTime: 15_000,
  })
  return (
    <div className="rounded-xl border border-border bg-card/40 p-3 space-y-2">
      <div className="flex items-center justify-between">
        <span className="text-sm font-semibold">{label}</span>
        <RefreshBtn loading={q.isFetching} onClick={() => void q.refetch()} />
      </div>
      {q.data ? <IntradayChart data={q.data} height={110} showAvg /> : <p className="py-6 text-center text-xs text-muted-foreground">{q.isLoading ? '串行加载中...' : '暂无数据'}</p>}
    </div>
  )
}

function fmtTime(iso?: string): string {
  if (!iso) return ''
  const d = new Date(iso)
  return Number.isNaN(d.getTime()) ? '' : d.toLocaleTimeString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' })
}

function SectorIntradayCard({ sector, sectorDate, day, tick }: { sector: SectorItem; sectorDate?: string; day: string; tick: number }) {
  const [expanded, setExpanded] = useState(false)
  const [manualLoading, setManualLoading] = useState(false)
  const [manualError, setManualError] = useState<string | null>(null)
  const queryClient = useQueryClient()
  const lastTickRef = useRef(tick)
  const queryKey = ['kpl-sec-intra', sector.code, day] as const
  const basePath = `/api/kpl/sector-intraday?code=${encodeURIComponent(sector.code)}${day ? `&date=${day}` : ''}` as const

  const q = useQuery({
    queryKey,
    queryFn: () => kplGet<SectorIntradayData>(basePath),
    enabled: expanded,
    staleTime: 10 * 60_000,
    gcTime: 30 * 60_000,
  })

  const hasCached = Boolean(queryClient.getQueryData<SectorIntradayData>(queryKey))

  const forceRefresh = async () => {
    setExpanded(true)
    setManualLoading(true)
    setManualError(null)
    try {
      const fresh = await kplGet<SectorIntradayData>(`${basePath}&refresh=1`)
      queryClient.setQueryData(queryKey, { ...fresh, cached: false })
    } catch (e) {
      setManualError(e instanceof Error ? e.message : '刷新失败')
    } finally {
      setManualLoading(false)
    }
  }

  useEffect(() => {
    if (!expanded || tick <= 0 || tick === lastTickRef.current) return
    lastTickRef.current = tick
    void q.refetch()
  }, [expanded, tick, q])

  const loading = q.isFetching || manualLoading
  const ts = fmtTime(q.data?.fetchedAt)

  return (
    <div className="rounded-xl border border-border bg-card/40 p-3 space-y-2">
      <div className="flex items-center justify-between gap-2">
        <button
          type="button"
          onClick={() => setExpanded((v) => !v)}
          className="flex min-w-0 flex-1 items-center gap-1.5 text-left hover:text-primary"
        >
          {expanded ? <ChevronDown size={14} className="shrink-0 text-muted-foreground" /> : <ChevronRight size={14} className="shrink-0 text-muted-foreground" />}
          <span className="truncate text-sm font-semibold">{sector.name}</span>
          <span className="shrink-0 rounded bg-red-500/10 px-1.5 py-0.5 text-[11px] font-medium text-red-600">
            {sectorDate ? `${sectorDate.slice(5)} 复盘 ` : ''}{sector.limitUpCount} 涨停
          </span>
          {!expanded && hasCached && <span className="shrink-0 rounded bg-muted px-1.5 py-0.5 text-[10px] text-muted-foreground">已缓存</span>}
        </button>
        <RefreshBtn loading={loading} onClick={() => void forceRefresh()} />
      </div>
      {expanded && (
        <div className="space-y-1.5">
          {q.data ? (
            <>
              <IntradayChart data={q.data} height={110} showAvg />
              <div className="flex items-center justify-between text-[10px] text-muted-foreground">
                <span>黄线=分时均线（时间累计） · {q.data.cached ? '缓存命中' : '已获取最新'}</span>
                {ts && <span className="tabular-nums">更新 {ts}</span>}
              </div>
            </>
          ) : (
            <p className="py-6 text-center text-xs text-muted-foreground">
              {loading ? '加载分时中...' : manualError || (q.isError ? '分时加载失败，点击刷新重试' : '暂无数据')}
            </p>
          )}
        </div>
      )}
      {sector.stocks.length > 0 && (
        <details className="border-t border-border/50 pt-1.5 text-[11px]">
          <summary className="cursor-pointer text-muted-foreground hover:text-foreground">
            展开{sectorDate ? ` ${sectorDate.slice(5)} ` : ''}涨停股与原因（{sector.stocks.length} 只）
          </summary>
          <ul className="mt-1.5 max-h-64 space-y-1 overflow-y-auto pr-1">
            {sector.stocks.map((s) => (
              <li key={s.code} className="space-y-0.5">
                <div className="flex items-center justify-between">
                  <a href={`/analysis?symbol=${s.code}`} className="font-medium hover:underline">{s.name}</a>
                  <span className="tabular-nums text-muted-foreground">{s.boards || '首板'} · 封单 {fmtYi(s.sealAmount)}</span>
                </div>
                {s.reason && <p className="text-[10px] leading-4 text-muted-foreground">{s.reason}</p>}
              </li>
            ))}
          </ul>
        </details>
      )}
    </div>
  )
}
