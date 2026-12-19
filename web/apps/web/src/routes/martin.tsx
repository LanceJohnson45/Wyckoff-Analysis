import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { RefreshCw, Target } from 'lucide-react'
import { screenReport } from '@wyckoff/shared'
import { WyckoffLoading } from '@/components/loading'
import { usePreferences } from '@/lib/preferences'
import { useMarketReport } from '@/lib/use-market-report'
import { requestShadowLedger } from '@/lib/shadow-ledger-api'
import { supabase } from '@/lib/supabase'
import { useAuthStore } from '@/stores/auth'
import { ReportView, type AttributionReport } from '@/routes/attribution'
import { shadowCopy } from '@/features/shadow-ledger/copy'
import { ShadowLedgerPanel } from '@/features/shadow-ledger/ledger-panel'
import { ShadowShowcasePanel } from '@/features/shadow-ledger/showcase-panel'

type MartinTab = 'tracking' | 'attribution' | 'shadow'

async function fetchMartinReport(): Promise<AttributionReport | null> {
  const { data, error } = await supabase
    .from('strategy_attribution_reports')
    .select(
      'report_date,market,window_start,window_end,horizons,signal_stats_json,score_bucket_stats_json,shadow_diff_stats_json,top_winners_json,top_losers_json,recommendations_json,created_at',
    )
    .eq('market', 'martin_us')
    .order('report_date', { ascending: false })
    .limit(1)
    .maybeSingle()
  if (error) throw new Error(error.message)
  return data
}

export function MartinPage() {
  const [tab, setTab] = useState<MartinTab>('tracking')
  return (
    <div className="h-full overflow-auto p-6">
      <header className="mb-6 flex flex-wrap items-start justify-between gap-4 border-b border-border pb-4">
        <div className="flex items-start gap-3">
          <span className="flex h-10 w-10 shrink-0 items-center justify-center rounded-lg bg-primary/10 text-primary">
            <Target size={20} />
          </span>
          <div>
            <p className="text-xs font-medium uppercase tracking-[0.18em] text-muted-foreground">Martin Luk · US Daily</p>
            <h1 className="mt-1 text-2xl font-semibold tracking-tight">Martin 趋势回调策略</h1>
            <p className="mt-1 max-w-3xl text-xs leading-5 text-muted-foreground">
              美股独立纯日 K 方案 A：D+1 突破信号日最高价（Buy Stop）触发入场，D.low/支撑位结构止损，跳空超 +4% 放弃追高，按单笔 1% 固定风险控制仓位。
            </p>
          </div>
        </div>
        <div className="inline-flex rounded-lg border border-border bg-muted/40 p-0.5 text-xs">
          {([['tracking', '候选跟踪'], ['attribution', '策略归因'], ['shadow', '影子账户']] as const).map(([key, label]) => (
            <button
              key={key}
              type="button"
              onClick={() => setTab(key)}
              className={`rounded-md px-3 py-1.5 font-medium transition-colors ${
                tab === key ? 'bg-background text-foreground shadow-sm' : 'text-muted-foreground hover:text-foreground'
              }`}
            >
              {label}
            </button>
          ))}
        </div>
      </header>
      {tab === 'tracking' ? <MartinTrackingTab /> : tab === 'attribution' ? <MartinAttributionTab /> : <MartinShadowTab />}
    </div>
  )
}

function MartinTrackingTab() {
  const { data, isPending, isError, refetch } = useMarketReport('us-screen', screenReport.parse)
  if (isPending) return <WyckoffLoading />
  if (isError || !data) {
    return (
      <div className="rounded-lg border border-border p-6 text-sm text-muted-foreground">
        暂无法读取美股 Martin 筛选数据。
        <button type="button" onClick={() => void refetch()} className="ml-3 underline">重试</button>
      </div>
    )
  }
  const rows = data.martin_candidates ?? []
  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-2 text-xs text-muted-foreground">
        <span>数据日期：{data.fetch_stats.as_of} · 美股候选 {rows.length} 只（点击代码可跳转单股分析查看事件排雷与 K 线）</span>
        <button type="button" onClick={() => void refetch()} className="inline-flex items-center gap-1 rounded border border-border px-2 py-1 hover:bg-muted">
          <RefreshCw size={12} /> 刷新
        </button>
      </div>
      <div className="overflow-x-auto rounded-xl border border-border">
        <table className="w-full min-w-[720px] text-left text-xs">
          <thead className="bg-muted/40 text-muted-foreground">
            <tr className="border-b border-border">
              <th className="p-3 font-medium">代码</th>
              <th className="p-3 font-medium">形态分支</th>
              <th className="p-3 font-medium">收盘价</th>
              <th className="p-3 font-medium">触发价 (Buy Stop)</th>
              <th className="p-3 font-medium">止损价 / 风险</th>
              <th className="p-3 font-medium">1%风险仓位上限</th>
              <th className="p-3 font-medium">ADR20 / RS20</th>
            </tr>
          </thead>
          <tbody className="divide-y divide-border/60 tabular-nums">
            {rows.map((r) => (
              <tr key={r.symbol} className="hover:bg-muted/20">
                <td className="p-3 font-semibold">
                  <a href={`/analysis?symbol=${encodeURIComponent(r.symbol)}`} className="hover:underline">
                    {r.symbol}
                  </a>
                </td>
                <td className="p-3">
                  <div className="flex flex-wrap gap-1">
                    {r.branches.map((b) => (
                      <span key={b} className="rounded bg-blue-500/10 px-1.5 py-0.5 text-[11px] text-blue-700 dark:text-blue-300">
                        {b === 'mature' ? '成熟趋势回调' : b === 'early' ? '早期突破首回踩' : b}
                      </span>
                    ))}
                    {r.contraction && <span className="rounded bg-emerald-500/10 px-1.5 py-0.5 text-[11px] text-emerald-700 dark:text-emerald-300">缩幅</span>}
                  </div>
                </td>
                <td className="p-3">{r.close.toFixed(2)}</td>
                <td className="p-3 font-semibold text-foreground">{r.trigger_high.toFixed(2)}</td>
                <td className="p-3 font-medium text-rose-700 dark:text-rose-300">{r.stop_low.toFixed(2)} (-{r.stop_dist_pct.toFixed(1)}%)</td>
                <td className="p-3 font-medium text-blue-700 dark:text-blue-300">≤ {r.stop_dist_pct > 0 ? Math.min(25, Math.round((100 / r.stop_dist_pct) * 10) / 10) : 0}%</td>
                <td className="p-3 text-muted-foreground">
                  {r.adr_20 != null ? `${r.adr_20.toFixed(1)}%` : '-'} / {r.rs_20 != null ? `${r.rs_20 >= 0 ? '+' : ''}${r.rs_20.toFixed(1)}%` : '-'}
                </td>
              </tr>
            ))}
            {!rows.length && (
              <tr><td colSpan={7} className="p-6 text-center text-muted-foreground">本期暂无符合窄止损条件的 Martin 美股候选。</td></tr>
            )}
          </tbody>
        </table>
      </div>
    </div>
  )
}

function MartinAttributionTab() {
  const report = useQuery({ queryKey: ['strategy-attribution-report', 'martin_us'], queryFn: fetchMartinReport })
  if (report.isLoading) return <WyckoffLoading />
  if (report.error) return <p className="text-sm text-destructive">{report.error instanceof Error ? report.error.message : '读取失败'}</p>
  if (!report.data) return <p className="text-sm text-muted-foreground">暂无 Martin 美股归因报告。</p>
  return <ReportView report={report.data} />
}

function MartinShadowTab() {
  const { locale } = usePreferences()
  const copy = shadowCopy(locale)
  const userId = useAuthStore((s) => s.user?.id)
  const [selectedAsOf, setSelectedAsOf] = useState<string | null>(null)
  const query = useQuery({
    queryKey: ['shadow-ledger', 'martin_us', userId || 'guest'],
    enabled: Boolean(userId) || import.meta.env.VITE_MARKET_SOURCE !== 'postgresql',
    queryFn: async () => {
      const { data: { session } } = await supabase.auth.getSession()
      return requestShadowLedger(session?.access_token, undefined, fetch, undefined, 'martin_us')
    },
  })
  if (query.isLoading) return <WyckoffLoading />
  if (query.isError || !query.data) {
    return <p className="text-sm text-destructive">{query.error instanceof Error ? query.error.message : copy.empty}</p>
  }
  const payload = query.data
  const selected = selectedAsOf || payload.asOf
  return (
    <div className="space-y-6">
      <p className="rounded-lg border border-border bg-muted/30 px-3 py-2 text-xs text-muted-foreground">
        Martin 美股独立影子账户（USD $100,000）：方案 A 次日 Buy Stop 突破入场、跳过 &gt;+4% 跳空、T+0 止损（隔夜跌穿按开盘价成交）、单笔 1% 固定风险仓位（单仓上限 25%）。
      </p>
      <ShadowShowcasePanel showcase={payload.showcase} copy={copy} showCta={payload.tier !== 'full'} />
      {payload.tier === 'full' && payload.ledger && (
        <ShadowLedgerPanel
          copy={copy}
          navDaily={payload.ledger.navDaily}
          positions={payload.ledger.positions}
          closedTrades={payload.ledger.closedTrades}
          events={payload.ledger.events}
          selectedAsOf={selected}
          onSelectAsOf={setSelectedAsOf}
        />
      )}
    </div>
  )
}
