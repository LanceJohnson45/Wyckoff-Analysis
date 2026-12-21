import { useState } from 'react'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { RefreshCw } from 'lucide-react'
import { apiUrl } from '@/lib/api-url'
import { supabase } from '@/lib/supabase'

export interface DepthInsightData {
  mode: 'intraday' | 'post_market'
  date: string
  sign: string
  up: number
  down: number
  limitUp: number
  actualLimitUp: number
  limitDown: number
  actualLimitDown: number
  volumeWan: number
  prevVolumeWan: number
  distribution: Array<{ bucket: string; count: number }>
  expression: {
    firstBoard: number
    secondBoard: number
    thirdBoard: number
    highBoard: number
    secondRate: number
    thirdRate: number
    highRate: number
    brokenRate: number
    prevLimitUpPerf: number
    prevContPerf: number
    prevBrokenPerf: number
    comment: string
  } | null
  brokenStocks: Array<{ code: string; name: string; changePct: number; sector: string }>
  fetchedAt: string
  cached?: boolean
}

async function fetchDepth(path: `/api/kpl/${string}`): Promise<DepthInsightData> {
  const { data: { session } } = await supabase.auth.getSession()
  const resp = await fetch(apiUrl(path), {
    headers: session?.access_token ? { Authorization: `Bearer ${session.access_token}` } : {},
  })
  if (!resp.ok) throw new Error(`HTTP ${resp.status}`)
  return (await resp.json()) as DepthInsightData
}

function fmtPct(v: number): string {
  return `${v >= 0 ? '+' : ''}${v.toFixed(2)}%`
}

function fmtYiFromWan(wan: number): string {
  return Number.isFinite(wan) && wan > 0 ? `${(wan / 10000).toFixed(0)}亿` : '-'
}

function DistBarChart({ items }: { items: Array<{ bucket: string; count: number }> }) {
  const maxVal = Math.max(...items.map((d) => d.count), 1)
  return (
    <div className="space-y-1.5">
      <div className="text-[11px] font-medium text-muted-foreground">全市场涨跌幅分布（-10% ~ +10%）</div>
      <div className="flex h-28 items-end gap-1 rounded-lg bg-muted/30 px-2 pt-3 pb-1">
        {items.map((d) => {
          const n = Number(d.bucket)
          const hPct = Math.max((d.count / maxVal) * 100, d.count > 0 ? 4 : 0)
          const barCls = n > 0 ? 'bg-red-500/80' : n < 0 ? 'bg-emerald-500/80' : 'bg-muted-foreground/40'
          return (
            <div key={d.bucket} className="flex h-full flex-1 flex-col items-center justify-end gap-0.5" title={`${d.bucket}%: ${d.count} 家`}>
              <span className="text-[9px] leading-none tabular-nums text-muted-foreground">{d.count > 0 ? d.count : ''}</span>
              <div className={`w-full rounded-t ${barCls}`} style={{ height: `${hPct}%`, minHeight: d.count > 0 ? '3px' : '0px' }} />
            </div>
          )
        })}
      </div>
      <div className="flex justify-between px-1 text-[9px] tabular-nums text-muted-foreground">
        <span>跌停/-10</span>
        <span>-5</span>
        <span>平</span>
        <span>+5</span>
        <span>+10/涨停</span>
      </div>
    </div>
  )
}

export function DepthInsightPanel({ day }: { day: string }) {
  const [manualLoading, setManualLoading] = useState(false)
  const queryClient = useQueryClient()
  const queryKey = ['kpl-depth-insight', day] as const
  const basePath = `/api/kpl/depth-insight${day ? `?date=${day}` : ''}` as const

  const q = useQuery({
    queryKey,
    queryFn: () => fetchDepth(basePath),
    staleTime: 10 * 60_000,
    gcTime: 30 * 60_000,
  })

  const refresh = async () => {
    setManualLoading(true)
    try {
      const fresh = await fetchDepth(`${basePath}${basePath.includes('?') ? '&' : '?'}refresh=1`)
      queryClient.setQueryData(queryKey, { ...fresh, cached: false })
    } finally {
      setManualLoading(false)
    }
  }

  const d = q.data
  const expr = d?.expression
  const volDelta = d && d.prevVolumeWan > 0 ? d.volumeWan - d.prevVolumeWan : 0

  return (
    <section className="rounded-xl border border-border bg-card/40 p-4 space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex flex-wrap items-center gap-2">
          <h2 className="text-sm font-semibold">深度透视看板</h2>
          {d && (
            <span className={`rounded px-1.5 py-0.5 text-[10px] font-medium ${d.mode === 'intraday' ? 'bg-red-500/10 text-red-600' : 'bg-muted text-muted-foreground'}`}>
              {d.mode === 'intraday' ? '盘中实时' : '盘后复盘'} · {d.date || '最新'}
            </span>
          )}
          {d?.sign && <span className="text-[11px] text-muted-foreground">{d.sign}</span>}
          {d && <span className="text-[10px] text-muted-foreground">({d.cached ? '缓存' : '最新'})</span>}
        </div>
        <button
          type="button"
          onClick={() => void refresh()}
          disabled={q.isFetching || manualLoading}
          className="inline-flex items-center gap-1 rounded border border-border px-2 py-1 text-[11px] text-muted-foreground hover:bg-muted hover:text-foreground disabled:opacity-50"
        >
          <RefreshCw size={11} className={q.isFetching || manualLoading ? 'animate-spin' : ''} /> 刷新
        </button>
      </div>

      {!d ? (
        <p className="text-xs text-muted-foreground">{q.isLoading ? '串行加载深度透视数据...' : '暂无数据，点击刷新重试'}</p>
      ) : (
        <>
          <div className="grid grid-cols-2 gap-2.5 sm:grid-cols-3 lg:grid-cols-6 text-xs tabular-nums">
            <div className="rounded-lg bg-muted/40 p-2.5">
              <div className="text-[11px] text-muted-foreground">两市成交额</div>
              <div className="mt-1 font-semibold">{fmtYiFromWan(d.volumeWan)}</div>
              <div className="text-[10px] text-muted-foreground">较昨 {volDelta >= 0 ? '+' : ''}{(volDelta / 10000).toFixed(0)}亿</div>
            </div>
            <div className="rounded-lg bg-muted/40 p-2.5">
              <div className="text-[11px] text-muted-foreground">实际涨停 / 跌停</div>
              <div className="mt-1 font-semibold">{d.actualLimitUp} / {d.actualLimitDown}</div>
              <div className="text-[10px] text-muted-foreground">含ST {d.limitUp} / {d.limitDown}</div>
            </div>
            {expr && (
              <>
                <div className="rounded-lg bg-muted/40 p-2.5">
                  <div className="text-[11px] text-muted-foreground">炸板率</div>
                  <div className="mt-1 font-semibold">{expr.brokenRate.toFixed(1)}%</div>
                  <div className="text-[10px] text-muted-foreground">晋级 2板 {expr.secondRate.toFixed(0)}% / 3板 {expr.thirdRate.toFixed(0)}%</div>
                </div>
                <div className="rounded-lg bg-muted/40 p-2.5">
                  <div className="text-[11px] text-muted-foreground">昨涨停溢价</div>
                  <div className={`mt-1 font-semibold ${expr.prevLimitUpPerf >= 0 ? 'text-red-600' : 'text-emerald-600'}`}>{fmtPct(expr.prevLimitUpPerf)}</div>
                </div>
                <div className="rounded-lg bg-muted/40 p-2.5">
                  <div className="text-[11px] text-muted-foreground">昨连板溢价</div>
                  <div className={`mt-1 font-semibold ${expr.prevContPerf >= 0 ? 'text-red-600' : 'text-emerald-600'}`}>{fmtPct(expr.prevContPerf)}</div>
                </div>
                <div className="rounded-lg bg-muted/40 p-2.5">
                  <div className="text-[11px] text-muted-foreground">昨破板表现</div>
                  <div className={`mt-1 font-semibold ${expr.prevBrokenPerf >= 0 ? 'text-red-600' : 'text-emerald-600'}`}>{fmtPct(expr.prevBrokenPerf)}</div>
                </div>
              </>
            )}
          </div>

          {expr?.comment ? (
            <p className="rounded-lg border border-border/60 bg-background/50 px-3 py-1.5 text-xs text-muted-foreground">
              情绪解读：<span className="font-medium text-foreground">{expr.comment}</span>
              <span className="ml-2">（首板 {expr.firstBoard} · 2板 {expr.secondBoard} · 3板 {expr.thirdBoard} · 高度板 {expr.highBoard}）</span>
            </p>
          ) : d.mode === 'intraday' ? (
            <p className="rounded-lg border border-border/60 bg-background/50 px-3 py-1.5 text-xs text-muted-foreground">
              当前为盘中实时数据（{d.date}）；连板晋级率、昨涨停溢价与炸板股列表需收盘复盘后生成。
            </p>
          ) : null}

          {d.distribution.length > 0 && <DistBarChart items={d.distribution} />}

          {d.brokenStocks.length > 0 && (
            <details className="border-t border-border/50 pt-2 text-xs">
              <summary className="cursor-pointer font-medium text-muted-foreground hover:text-foreground">
                展开炸板股列表（{d.brokenStocks.length} 只）
              </summary>
              <ul className="mt-2 grid gap-1.5 sm:grid-cols-2 lg:grid-cols-3 tabular-nums">
                {d.brokenStocks.map((s) => (
                  <li key={s.code} className="flex items-center justify-between gap-2 rounded bg-muted/30 px-2 py-1">
                    <a href={`/analysis?symbol=${s.code}`} className="shrink-0 font-medium hover:underline">{s.name}</a>
                    <span className="truncate text-[10px] text-muted-foreground">{s.sector}</span>
                    <span className={`shrink-0 ${s.changePct >= 0 ? 'text-red-600' : 'text-emerald-600'}`}>{fmtPct(s.changePct)}</span>
                  </li>
                ))}
              </ul>
            </details>
          )}
        </>
      )}
    </section>
  )
}
