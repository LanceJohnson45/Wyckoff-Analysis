import { RefreshCw } from 'lucide-react'

export interface CnWaterLevelData {
  date: string
  sampleSize: number
  avgPrice: number
  min250: number
  max250: number
  channelPosPct: number
  percentile250: number
  aboveMa20Pct: number
  aboveMa60Pct: number
  series: Array<{ date: string; avgPrice: number }>
  fetchedAt: string
}

export function WaterLevelCard({
  data,
  loading,
  onRefresh,
}: {
  data?: CnWaterLevelData
  loading: boolean
  onRefresh: () => void
}) {
  const pts = data?.series ?? []
  const w = 320
  const h = 64
  const vals = pts.map((p) => p.avgPrice)
  const lo = vals.length ? Math.min(...vals) : 0
  const hi = vals.length ? Math.max(...vals) : 1
  const span = Math.max(hi - lo, 1e-4)
  const path = pts
    .map((p, i) => {
      const x = (i / Math.max(pts.length - 1, 1)) * w
      const y = h - 6 - ((p.avgPrice - lo) / span) * (h - 12)
      return `${i === 0 ? 'M' : 'L'}${x.toFixed(1)},${y.toFixed(1)}`
    })
    .join(' ')

  return (
    <section className="rounded-xl border border-border bg-card/40 p-4 space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex flex-wrap items-center gap-2">
          <h2 className="text-sm font-semibold">全市场真实水位（平均股价 &amp; 均线广度）</h2>
          {data && (
            <span className="rounded bg-muted px-1.5 py-0.5 text-[10px] tabular-nums text-muted-foreground">
              {data.date} · {data.sampleSize} 只 A 股
            </span>
          )}
        </div>
        <button
          type="button"
          onClick={onRefresh}
          disabled={loading}
          className="inline-flex items-center gap-1 rounded-md border border-border px-2 py-1 text-xs text-muted-foreground hover:bg-accent disabled:opacity-50"
        >
          <RefreshCw size={12} className={loading ? 'animate-spin' : ''} /> 刷新
        </button>
      </div>

      {data ? (
        <WaterLevelGrid data={data} pts={pts} path={path} w={w} h={h} />
      ) : (
        <p className="text-xs text-muted-foreground">{loading ? '正在计算全市场水位...' : '暂无全市场水位数据'}</p>
      )}
    </section>
  )
}

function WaterLevelGrid({
  data,
  pts,
  path,
  w,
  h,
}: {
  data: CnWaterLevelData
  pts: Array<{ date: string; avgPrice: number }>
  path: string
  w: number
  h: number
}) {
  return (
    <div className="grid gap-3 md:grid-cols-4">
      <div className="rounded-lg border border-border/60 bg-background/60 p-3">
        <div className="text-[11px] text-muted-foreground">全市场平均股价</div>
        <div className="mt-1 text-lg font-semibold tabular-nums">{data.avgPrice.toFixed(2)} 元</div>
        <div className="mt-1 text-[10px] tabular-nums text-muted-foreground">
          近250日区间 {data.min250} ~ {data.max250}
        </div>
      </div>

      <div className="rounded-lg border border-border/60 bg-background/60 p-3">
        <div className="text-[11px] text-muted-foreground">250 日通道位置 / 历史分位</div>
        <div className="mt-1 text-lg font-semibold tabular-nums">
          {data.channelPosPct}% <span className="text-xs font-normal text-muted-foreground">/ {data.percentile250}%</span>
        </div>
        <div className="mt-1.5 h-1.5 w-full overflow-hidden rounded-full bg-muted">
          <div
            className="h-full rounded-full bg-primary"
            style={{ width: `${Math.min(100, Math.max(0, data.channelPosPct))}%` }}
          />
        </div>
      </div>

      <div className="rounded-lg border border-border/60 bg-background/60 p-3">
        <div className="text-[11px] text-muted-foreground">站上 MA20 / MA60 个股占比</div>
        <div className="mt-1 flex items-baseline gap-2 text-lg font-semibold tabular-nums">
          <span className={data.aboveMa20Pct >= 50 ? 'text-red-600' : 'text-emerald-600'}>{data.aboveMa20Pct}%</span>
          <span className="text-xs font-normal text-muted-foreground">/</span>
          <span className={data.aboveMa60Pct >= 50 ? 'text-red-600' : 'text-emerald-600'}>{data.aboveMa60Pct}%</span>
        </div>
        <div className="mt-1 text-[10px] text-muted-foreground">
          {data.aboveMa60Pct < 30 ? '个股偏冷/磨底区' : data.aboveMa60Pct > 70 ? '普涨高位注意分化' : '中性震荡区间'}
        </div>
      </div>

      <div className="rounded-lg border border-border/60 bg-background/60 p-3">
        <div className="flex items-center justify-between text-[11px] text-muted-foreground">
          <span>近 60 日平均股价</span>
          <span className="tabular-nums">{pts[0]?.date.slice(5)}~{pts[pts.length - 1]?.date.slice(5)}</span>
        </div>
        {path ? (
          <svg viewBox={`0 0 ${w} ${h}`} className="mt-1 h-12 w-full">
            <path d={path} fill="none" stroke="currentColor" className="text-primary" strokeWidth="1.8" />
          </svg>
        ) : (
          <p className="mt-3 text-xs text-muted-foreground">暂无趋势</p>
        )}
      </div>
    </div>
  )
}
