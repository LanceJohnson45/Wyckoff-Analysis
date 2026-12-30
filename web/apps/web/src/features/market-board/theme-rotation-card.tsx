import { Flame, RefreshCw, Snowflake } from 'lucide-react'

export type ThemeLifecycle = 'launch' | 'expand' | 'hold' | 'fade'

export interface ThemeRotationItem {
  sector: string
  prevCount: number
  currCount: number
  delta: number
  status: ThemeLifecycle
  statusLabel: string
  topBoard: number
  totalSealAmount: number
  leaders: Array<{ code: string; name: string; boardText: string; firstSealTime: string }>
}

export interface CnThemeRotationData {
  prevDate: string
  currDate: string
  heating: ThemeRotationItem[]
  cooling: ThemeRotationItem[]
  fetchedAt: string
}

const STATUS_STYLE: Record<ThemeLifecycle, string> = {
  launch: 'bg-red-500/15 text-red-600',
  expand: 'bg-amber-500/15 text-amber-700 dark:text-amber-300',
  hold: 'bg-muted text-muted-foreground',
  fade: 'bg-emerald-500/15 text-emerald-700 dark:text-emerald-300',
}

export function ThemeRotationCard({
  data,
  loading,
  onRefresh,
}: {
  data?: CnThemeRotationData
  loading: boolean
  onRefresh: () => void
}) {
  return (
    <section className="rounded-xl border border-border bg-card/40 p-4 space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex flex-wrap items-center gap-2">
          <h2 className="text-sm font-semibold">主线概念昨今对比（升温 vs 退潮）</h2>
          {data && (
            <span className="rounded bg-muted px-1.5 py-0.5 text-[10px] tabular-nums text-muted-foreground">
              {data.prevDate} → {data.currDate}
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
        <div className="grid gap-3 md:grid-cols-2">
          <RotationColumn title="升温主线（启动 / 扩散）" icon={<Flame size={14} className="text-red-500" />} items={data.heating} emptyText="今日无明显升温主线" />
          <RotationColumn title="退潮主线（收敛 / 退潮）" icon={<Snowflake size={14} className="text-emerald-600" />} items={data.cooling} emptyText="今日无明显退潮主线" />
        </div>
      ) : (
        <p className="text-xs text-muted-foreground">{loading ? '正在对比昨今主线涨停变化...' : '暂无主线轮动数据'}</p>
      )}
    </section>
  )
}

function RotationColumn({
  title,
  icon,
  items,
  emptyText,
}: {
  title: string
  icon: React.ReactNode
  items: ThemeRotationItem[]
  emptyText: string
}) {
  return (
    <div className="rounded-lg border border-border/60 bg-background/60 p-3 space-y-2">
      <div className="flex items-center gap-1.5 text-xs font-semibold">
        {icon}
        <span>{title}</span>
      </div>
      {items.length ? (
        <ul className="space-y-2 text-xs">
          {items.map((item) => (
            <li key={item.sector} className="rounded-md border border-border/50 px-2.5 py-2 space-y-1">
              <div className="flex items-center justify-between gap-2">
                <div className="flex items-center gap-1.5">
                  <span className="font-medium">{item.sector}</span>
                  <span className={`rounded px-1.5 py-0.5 text-[10px] font-medium ${STATUS_STYLE[item.status]}`}>
                    {item.statusLabel}
                  </span>
                </div>
                <span className="tabular-nums text-[11px] text-muted-foreground">
                  {item.prevCount} → <strong className="text-foreground">{item.currCount}</strong> 只
                  <span className={`ml-1 font-medium ${item.delta > 0 ? 'text-red-600' : 'text-emerald-600'}`}>
                    ({item.delta > 0 ? '+' : ''}{item.delta})
                  </span>
                </span>
              </div>
              {item.leaders.length > 0 && (
                <div className="flex flex-wrap gap-1.5 text-[10px] text-muted-foreground">
                  {item.leaders.map((l) => (
                    <a key={l.code} href={`/analysis?symbol=${l.code}`} className="rounded bg-muted/70 px-1.5 py-0.5 hover:text-foreground">
                      {l.name} · {l.boardText}{l.firstSealTime ? ` ${l.firstSealTime}` : ''}
                    </a>
                  ))}
                </div>
              )}
            </li>
          ))}
        </ul>
      ) : (
        <p className="text-xs text-muted-foreground">{emptyText}</p>
      )}
    </div>
  )
}
