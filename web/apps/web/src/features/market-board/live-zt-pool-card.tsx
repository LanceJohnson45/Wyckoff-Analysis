import { useState } from 'react'
import { RefreshCw } from 'lucide-react'

export interface LiveZtStock {
  code: string
  name: string
  price: number
  changePct: number
  boards: number
  boardText: string
  sealAmount: number
  firstSealTime: string
  brokenCount: number
  sector: string
}

export interface LiveZtSectorGroup {
  sector: string
  count: number
  totalSealAmount: number
  stocks: LiveZtStock[]
}

export interface LiveZtPoolData {
  date: string
  total: number
  groups: LiveZtSectorGroup[]
  stocks: LiveZtStock[]
  fetchedAt: string
  cached: boolean
}

function fmtYi(v: number): string {
  if (!Number.isFinite(v) || v <= 0) return '-'
  return v >= 1e8 ? `${(v / 1e8).toFixed(2)}亿` : `${(v / 1e4).toFixed(0)}万`
}

function fmtTime(iso?: string): string {
  if (!iso) return ''
  const d = new Date(iso)
  return Number.isNaN(d.getTime()) ? '' : d.toLocaleTimeString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' })
}

export function LiveZtPoolCard({
  data,
  loading,
  onRefresh,
}: {
  data?: LiveZtPoolData
  loading: boolean
  onRefresh: () => void
}) {
  const [activeSector, setActiveSector] = useState<string>('ALL')
  const groups = data?.groups ?? []
  const visible = activeSector === 'ALL'
    ? (data?.stocks ?? [])
    : (groups.find((g) => g.sector === activeSector)?.stocks ?? [])
  const ts = fmtTime(data?.fetchedAt)

  return (
    <section className="rounded-xl border border-border bg-card/40 p-4 space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex flex-wrap items-center gap-2">
          <h2 className="text-sm font-semibold">
            今日实时涨停池（{data?.date || '加载中'} · 共 {data?.total ?? 0} 只）
          </h2>
          <span className="rounded bg-emerald-500/10 px-1.5 py-0.5 text-[10px] font-medium text-emerald-700 dark:text-emerald-300">
            东方财富实时{data ? ` · ${data.cached ? '缓存' : '最新'}` : ''}
          </span>
          {ts && <span className="text-[10px] tabular-nums text-muted-foreground">更新 {ts}</span>}
        </div>
        <button
          type="button"
          onClick={onRefresh}
          disabled={loading}
          className="inline-flex items-center gap-1 rounded-md border border-border px-2 py-1 text-xs text-muted-foreground hover:bg-accent disabled:opacity-50"
        >
          <RefreshCw size={12} className={loading ? 'animate-spin' : ''} />
          刷新
        </button>
      </div>

      {groups.length > 0 && (
        <div className="flex flex-wrap gap-1.5 text-xs">
          <button
            type="button"
            onClick={() => setActiveSector('ALL')}
            className={`rounded-md border px-2 py-0.5 ${activeSector === 'ALL' ? 'border-primary bg-primary/10 font-medium text-primary' : 'border-border text-muted-foreground hover:bg-accent'}`}
          >
            全部 ({data?.total ?? 0})
          </button>
          {groups.map((g) => (
            <button
              key={g.sector}
              type="button"
              onClick={() => setActiveSector(g.sector)}
              className={`rounded-md border px-2 py-0.5 ${activeSector === g.sector ? 'border-primary bg-primary/10 font-medium text-primary' : 'border-border text-muted-foreground hover:bg-accent'}`}
            >
              {g.sector} ({g.count})
            </button>
          ))}
        </div>
      )}

      {visible.length > 0 ? (
        <LiveZtTable stocks={visible} />
      ) : (
        <p className="text-xs text-muted-foreground">{loading ? '正在拉取实时涨停池...' : '暂无涨停股数据'}</p>
      )}
    </section>
  )
}

function LiveZtTable({ stocks }: { stocks: LiveZtStock[] }) {
  return (
    <div className="max-h-80 overflow-y-auto rounded-lg border border-border/60">
      <table className="w-full text-left text-xs tabular-nums">
        <thead className="sticky top-0 bg-muted/80 text-[11px] text-muted-foreground backdrop-blur">
          <tr>
            <th className="px-2.5 py-1.5">标的</th>
            <th className="px-2 py-1.5">行业</th>
            <th className="px-2 py-1.5">板数</th>
            <th className="px-2 py-1.5 text-right">现价 / 涨幅</th>
            <th className="px-2 py-1.5 text-right">首封</th>
            <th className="px-2 py-1.5 text-right">封单额</th>
            <th className="px-2.5 py-1.5 text-right">炸板</th>
          </tr>
        </thead>
        <tbody className="divide-y divide-border/50">
          {stocks.map((s) => (
            <tr key={s.code} className="hover:bg-accent/40">
              <td className="px-2.5 py-1.5 font-medium">
                <a href={`/analysis?symbol=${s.code}`} className="hover:underline">
                  {s.name} <span className="text-[10px] text-muted-foreground">{s.code}</span>
                </a>
              </td>
              <td className="px-2 py-1.5 text-muted-foreground">{s.sector}</td>
              <td className="px-2 py-1.5">
                <span className={`rounded px-1.5 py-0.5 text-[10px] font-medium ${s.boards >= 2 ? 'bg-red-500/15 text-red-600' : 'bg-muted text-muted-foreground'}`}>
                  {s.boardText}
                </span>
              </td>
              <td className="px-2 py-1.5 text-right text-red-600">
                {s.price.toFixed(2)} (+{s.changePct.toFixed(2)}%)
              </td>
              <td className="px-2 py-1.5 text-right text-muted-foreground">{s.firstSealTime || '-'}</td>
              <td className="px-2 py-1.5 text-right">{fmtYi(s.sealAmount)}</td>
              <td className="px-2.5 py-1.5 text-right text-muted-foreground">{s.brokenCount}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}
