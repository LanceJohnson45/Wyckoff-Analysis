import { RefreshCw } from 'lucide-react'

export interface BroadEtfItem {
  code: string
  name: string
  date: string
  close: number
  pctChg: number
  ret5dPct: number
  amountYi: number
  volRatio20d: number
  aboveMa20: boolean
  bias20Pct: number
}

export interface BroadEtfFlowData {
  date: string
  items: BroadEtfItem[]
  fetchedAt: string
}

export function BroadEtfCard({
  data,
  loading,
  onRefresh,
}: {
  data?: BroadEtfFlowData
  loading: boolean
  onRefresh: () => void
}) {
  return (
    <section className="rounded-xl border border-border bg-card/40 p-4 space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex flex-wrap items-center gap-2">
          <h2 className="text-sm font-semibold">核心宽基 ETF 资金与量能动向（大资金托底追踪）</h2>
          {data?.date && (
            <span className="rounded bg-muted px-1.5 py-0.5 text-[10px] tabular-nums text-muted-foreground">
              {data.date} · 本地日线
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

      {data?.items.length ? (
        <div className="grid gap-2.5 sm:grid-cols-2 lg:grid-cols-3">
          {data.items.map((etf) => (
            <a
              key={etf.code}
              href={`/analysis?symbol=${etf.code}`}
              className="rounded-lg border border-border/60 bg-background/60 p-3 hover:border-primary/50 transition space-y-1.5"
            >
              <div className="flex items-center justify-between gap-2">
                <div className="font-medium text-xs">
                  {etf.name} <span className="text-[10px] text-muted-foreground">{etf.code}</span>
                </div>
                <span className={`text-xs font-semibold tabular-nums ${etf.pctChg >= 0 ? 'text-red-600' : 'text-emerald-600'}`}>
                  {etf.close.toFixed(3)} ({etf.pctChg >= 0 ? '+' : ''}{etf.pctChg.toFixed(2)}%)
                </span>
              </div>
              <div className="flex flex-wrap items-center justify-between gap-1 text-[11px] tabular-nums text-muted-foreground">
                <span>成交 {etf.amountYi.toFixed(1)} 亿</span>
                <span className={etf.volRatio20d >= 1.3 ? 'font-medium text-amber-600' : ''}>
                  20日量比 {etf.volRatio20d.toFixed(2)}x{etf.volRatio20d >= 1.3 ? ' 放量' : ''}
                </span>
                <span className={etf.ret5dPct >= 0 ? 'text-red-600' : 'text-emerald-600'}>
                  5日 {etf.ret5dPct >= 0 ? '+' : ''}{etf.ret5dPct.toFixed(1)}%
                </span>
              </div>
              <div className="text-[10px] tabular-nums text-muted-foreground">
                MA20：{etf.aboveMa20 ? '上方' : '下方'} ({etf.bias20Pct >= 0 ? '+' : ''}{etf.bias20Pct.toFixed(1)}%)
              </div>
            </a>
          ))}
        </div>
      ) : (
        <p className="text-xs text-muted-foreground">{loading ? '正在读取宽基 ETF 动向...' : '暂无宽基 ETF 数据'}</p>
      )}
    </section>
  )
}
