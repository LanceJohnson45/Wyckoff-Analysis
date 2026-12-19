export interface IntradayPoint {
  time: string
  price: number
  avgPrice: number
  volume: number
}

export interface IntradayData {
  code: string
  date: string
  preclose: number
  points: IntradayPoint[]
  tradingOpen: boolean
}

export function IntradayChart({
  data,
  height = 140,
  showAvg = true,
}: {
  data: IntradayData
  height?: number
  showAvg?: boolean
}) {
  const pts = data.points
  if (pts.length < 2) {
    return <div className="flex h-24 items-center justify-center text-xs text-muted-foreground">暂无分时数据</div>
  }
  const first = pts[0]
  const tail = pts[pts.length - 1]
  const mid = pts[Math.floor(pts.length / 2)]
  if (!first || !tail || !mid) {
    return <div className="flex h-24 items-center justify-center text-xs text-muted-foreground">暂无分时数据</div>
  }
  const base = data.preclose > 0 ? data.preclose : first.price
  const last = tail.price
  const pct = base > 0 ? ((last / base - 1) * 100) : 0
  const maxDiff = Math.max(
    ...pts.map((p) => Math.abs(p.price - base)),
    base * 0.005,
  )
  const minP = base - maxDiff * 1.1
  const maxP = base + maxDiff * 1.1
  const range = maxP - minP || 1
  const w = 320
  const h = height
  const toX = (i: number) => (i / Math.max(pts.length - 1, 1)) * w
  const toY = (p: number) => h - 10 - ((p - minP) / range) * (h - 20)
  const line = pts.map((p, i) => `${i === 0 ? 'M' : 'L'}${toX(i).toFixed(1)},${toY(p.price).toFixed(1)}`).join(' ')
  const avgLine = showAvg
    ? pts.map((p, i) => `${i === 0 ? 'M' : 'L'}${toX(i).toFixed(1)},${toY(p.avgPrice).toFixed(1)}`).join(' ')
    : ''
  const baseY = toY(base).toFixed(1)
  const color = pct >= 0 ? '#dc2626' : '#059669'

  return (
    <div className="space-y-1">
      <div className="flex items-center justify-between text-xs tabular-nums">
        <span className={pct >= 0 ? 'font-semibold text-red-600' : 'font-semibold text-emerald-600'}>
          {last.toFixed(2)} ({pct >= 0 ? '+' : ''}{pct.toFixed(2)}%)
        </span>
        <span className="text-[11px] text-muted-foreground">昨收 {base.toFixed(2)} · {data.date || '最新'}</span>
      </div>
      <svg viewBox={`0 0 ${w} ${h}`} className="w-full overflow-visible rounded bg-muted/20" style={{ height }}>
        <line x1="0" y1={baseY} x2={w} y2={baseY} stroke="currentColor" strokeOpacity="0.25" strokeDasharray="4 3" strokeWidth="1" />
        <path d={line} fill="none" stroke={color} strokeWidth="1.6" />
        {showAvg && <path d={avgLine} fill="none" stroke="#d97706" strokeWidth="1" strokeOpacity="0.85" />}
      </svg>
      <div className="flex justify-between text-[10px] text-muted-foreground tabular-nums">
        <span>{first.time}</span>
        <span>{mid.time}</span>
        <span>{tail.time}</span>
      </div>
    </div>
  )
}
