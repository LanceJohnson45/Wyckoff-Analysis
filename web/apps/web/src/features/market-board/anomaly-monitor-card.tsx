import { RefreshCw, ShieldAlert } from 'lucide-react'

export type AnomalyLevel = 'severe_hit' | 'severe_warn' | 'normal_hit' | 'near_normal' | 'safe'

export interface CnAnomalyItem {
  code: string
  name: string
  boards: number
  boardText: string
  sector: string
  level: AnomalyLevel
  levelLabel: string
  dev3dPct: number
  dev10dPct: number
  dev30dPct: number
  roomNormalPct: number
  roomSeverePct: number
  severeWindow: '10d' | '30d'
}

export interface CnAnomalyMonitorData {
  date: string
  total: number
  counts: Record<AnomalyLevel, number>
  items: CnAnomalyItem[]
  fetchedAt: string
}

const BADGE_STYLE: Record<AnomalyLevel, string> = {
  severe_hit: 'bg-red-600 text-white',
  severe_warn: 'bg-red-500/15 text-red-600',
  normal_hit: 'bg-amber-500/15 text-amber-700 dark:text-amber-300',
  near_normal: 'bg-blue-500/15 text-blue-700 dark:text-blue-300',
  safe: 'bg-muted text-muted-foreground',
}

export function AnomalyMonitorCard({
  data,
  loading,
  onRefresh,
}: {
  data?: CnAnomalyMonitorData
  loading: boolean
  onRefresh: () => void
}) {
  const counts = data?.counts
  return (
    <section className="rounded-xl border border-border bg-card/40 p-4 space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex flex-wrap items-center gap-2">
          <ShieldAlert size={15} className="text-amber-600" />
          <h2 className="text-sm font-semibold">
            交易所异动 / 严重异动剩余空间监测（{data?.date || '加载中'} · {data?.total ?? 0} 只热门涨停股）
          </h2>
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

      {counts && (
        <div className="flex flex-wrap gap-2 text-[11px] tabular-nums">
          <span className="rounded px-2 py-0.5 bg-red-600/15 text-red-600 font-medium">已触严重 {counts.severe_hit}</span>
          <span className="rounded px-2 py-0.5 bg-red-500/10 text-red-600">严重预警 {counts.severe_warn}</span>
          <span className="rounded px-2 py-0.5 bg-amber-500/15 text-amber-700 dark:text-amber-300">已触普通 {counts.normal_hit}</span>
          <span className="rounded px-2 py-0.5 bg-blue-500/10 text-blue-700 dark:text-blue-300">临界 {counts.near_normal}</span>
          <span className="rounded px-2 py-0.5 bg-muted text-muted-foreground">未触发 {counts.safe}</span>
          <span className="ml-auto text-[10px] text-muted-foreground">口径：(阈值 − 当前偏离) / (1 + 同期收益)</span>
        </div>
      )}

      {data?.items.length ? (
        <AnomalyTable items={data.items} />
      ) : (
        <p className="text-xs text-muted-foreground">{loading ? '正在测算异动剩余空间...' : '暂无异动监测标的'}</p>
      )}
    </section>
  )
}

function AnomalyTable({ items }: { items: CnAnomalyItem[] }) {
  return (
    <div className="max-h-72 overflow-y-auto rounded-lg border border-border/60">
      <table className="w-full text-left text-xs tabular-nums">
        <thead className="sticky top-0 bg-muted/80 text-[11px] text-muted-foreground backdrop-blur">
          <tr>
            <th className="px-2.5 py-1.5">标的</th>
            <th className="px-2 py-1.5">状态</th>
            <th className="px-2 py-1.5">连板 / 行业</th>
            <th className="px-2 py-1.5 text-right">3日偏离</th>
            <th className="px-2 py-1.5 text-right">距普通异动</th>
            <th className="px-2.5 py-1.5 text-right">距严重异动</th>
          </tr>
        </thead>
        <tbody className="divide-y divide-border/50">
          {items.map((item) => (
            <tr key={item.code} className="hover:bg-accent/40">
              <td className="px-2.5 py-1.5 font-medium">
                <a href={`/analysis?symbol=${item.code}`} className="hover:underline">
                  {item.name} <span className="text-[10px] text-muted-foreground">{item.code}</span>
                </a>
              </td>
              <td className="px-2 py-1.5">
                <span className={`rounded px-1.5 py-0.5 text-[10px] font-medium ${BADGE_STYLE[item.level]}`}>
                  {item.levelLabel}
                </span>
              </td>
              <td className="px-2 py-1.5 text-muted-foreground">{item.boardText} · {item.sector}</td>
              <td className="px-2 py-1.5 text-right">{item.dev3dPct >= 0 ? '+' : ''}{item.dev3dPct}%</td>
              <td className="px-2 py-1.5 text-right">
                {item.roomNormalPct <= 0 ? '已触发' : `+${item.roomNormalPct}%`}
              </td>
              <td className="px-2.5 py-1.5 text-right font-medium">
                {item.roomSeverePct <= 0 ? (
                  <span className="text-red-600">已触及({item.severeWindow})</span>
                ) : (
                  <span className={item.roomSeverePct <= 15 ? 'text-red-600' : 'text-muted-foreground'}>
                    +{item.roomSeverePct}% ({item.severeWindow})
                  </span>
                )}
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}
