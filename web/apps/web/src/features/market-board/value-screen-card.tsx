import { RefreshCw, Sparkles } from 'lucide-react'

export interface CnValuePick {
  code: string
  name: string
  industry: string
  isCyclical: boolean
  price: number
  totalMvYi: number
  peTtm: number
  pb: number
  roe: number
  min5Roe?: number
  prEff: number
  fScore?: number
  fScoreRating?: string
  ocfNi3yOk?: boolean
  ocfNi3yYears?: number
  riskFlags: string[]
}

export interface CnValueScreenResult {
  asOf: string
  scanned: number
  qualified: number
  picks: CnValuePick[]
  fetchedAt: string
  cached: boolean
}

export function ValueScreenCard({
  data,
  loading,
  onRun,
}: {
  data?: CnValueScreenResult
  loading: boolean
  onRun: () => void
}) {
  return (
    <section className="rounded-xl border border-border bg-card/40 p-4 space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex flex-wrap items-center gap-2">
          <Sparkles size={15} className="text-primary" />
          <h2 className="text-sm font-semibold">基本面价值质量选股（行业 PR + F-Score + 3年现金流）</h2>
          {data && (
            <span className="rounded bg-muted px-1.5 py-0.5 text-[10px] tabular-nums text-muted-foreground">
              {data.asOf} · 细筛 {data.scanned} → 达标 {data.qualified} 只
            </span>
          )}
        </div>
        <button
          type="button"
          onClick={onRun}
          disabled={loading}
          className="inline-flex items-center gap-1 rounded-md border border-border px-2.5 py-1 text-xs text-muted-foreground hover:bg-accent disabled:opacity-50"
        >
          <RefreshCw size={12} className={loading ? 'animate-spin' : ''} />
          {data ? '重新筛选' : '按需运行'}
        </button>
      </div>

      {data?.picks.length ? (
        <ValueScreenTable picks={data.picks} />
      ) : (
        <p className="text-xs text-muted-foreground">
          {loading ? '正在拉取低估候选并逐只校验 F-Score 与 3 年现金流（约 5 秒）...' : '按需触发：点击右上角「按需运行」，基于行业差异化 PR 估值、Piotroski F-Score 与 3 年现金流含金量筛选高性价比标的。'}
        </p>
      )}
    </section>
  )
}

function ValueScreenTable({ picks }: { picks: CnValuePick[] }) {
  return (
    <div className="max-h-80 overflow-y-auto rounded-lg border border-border/60">
      <table className="w-full text-left text-xs tabular-nums">
        <thead className="sticky top-0 bg-muted/80 text-[11px] text-muted-foreground backdrop-blur">
          <tr>
            <th className="px-2.5 py-1.5">标的</th>
            <th className="px-2 py-1.5">行业</th>
            <th className="px-2 py-1.5 text-right">PR估值</th>
            <th className="px-2 py-1.5 text-right">PE / ROE</th>
            <th className="px-2 py-1.5 text-center">F-Score</th>
            <th className="px-2 py-1.5 text-center">3年现金流</th>
            <th className="px-2.5 py-1.5">风控提示</th>
          </tr>
        </thead>
        <tbody className="divide-y divide-border/50">
          {picks.map((p) => (
            <tr key={p.code} className="hover:bg-accent/40">
              <td className="px-2.5 py-1.5 font-medium">
                <a href={`/analysis?symbol=${p.code}`} className="hover:underline">
                  {p.name} <span className="text-[10px] text-muted-foreground">{p.code}</span>
                </a>
              </td>
              <td className="px-2 py-1.5 text-muted-foreground">
                {p.industry}{p.isCyclical ? ' (周期)' : ''}
              </td>
              <td className="px-2 py-1.5 text-right font-semibold text-primary">{p.prEff.toFixed(2)}</td>
              <td className="px-2 py-1.5 text-right">{p.peTtm.toFixed(1)} / {p.roe.toFixed(1)}%</td>
              <td className="px-2 py-1.5 text-center">
                {p.fScore !== undefined ? `${p.fScore}/9` : '-'}
              </td>
              <td className="px-2 py-1.5 text-center">
                {p.ocfNi3yOk === true ? (
                  <span className="rounded bg-emerald-500/15 px-1.5 py-0.5 text-[10px] text-emerald-700 dark:text-emerald-300">达标</span>
                ) : p.ocfNi3yOk === false ? (
                  <span className="text-[10px] text-muted-foreground">{p.ocfNi3yYears ?? 0}/3</span>
                ) : '-'}
              </td>
              <td className="px-2.5 py-1.5 text-[10px] text-amber-700 dark:text-amber-300">
                {p.riskFlags[0] || '无高危提示'}
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}
