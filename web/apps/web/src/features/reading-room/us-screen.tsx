import { useState } from 'react'
import { useMarketReport } from '@/lib/use-market-report'
import { screenReport, type ScreenMarket } from '@wyckoff/shared'
import { usePreferences } from '@/lib/preferences'
import { describeTrigger } from './wyckoff-trigger-guide'

function TagPills({ tags }: { tags?: { industry?: string; industrySw?: string; concepts?: string[]; indexFunds?: string[] } }) {
  if (!tags) return null
  const industry = [tags.industry, tags.industrySw].filter(Boolean).join(' / ')
  const concepts = (tags.concepts ?? []).slice(0, 4)
  const funds = (tags.indexFunds ?? []).slice(0, 2)
  if (!industry && !concepts.length && !funds.length) return null
  return (
    <div className="mt-1 flex flex-wrap gap-1 text-[11px]">
      {industry && <span className="rounded bg-blue-500/10 px-1.5 py-0.5 text-blue-700 dark:text-blue-300">{industry}</span>}
      {concepts.map((c) => <span key={c} className="rounded bg-muted px-1.5 py-0.5 text-muted-foreground">{c}</span>)}
      {funds.map((f) => <span key={f} className="rounded bg-emerald-500/10 px-1.5 py-0.5 text-emerald-700 dark:text-emerald-300">{f}</span>)}
    </div>
  )
}

export function UsScreen() {
  const zh = usePreferences().locale === 'zh-CN'
  const [market, setMarket] = useState<ScreenMarket>('cn')
  const [tab, setTab] = useState<'candidates' | 'trend'>('candidates')
  const { data, isPending, refetch } = useMarketReport(`${market}-screen`, screenReport.parse)
  const label = market === 'cn' ? (zh ? 'A股' : 'CN') : (zh ? '美股' : 'US')
  const picker = <div className="flex gap-1 text-xs">
    {(['cn', 'us'] as const).map(item => <button
      key={item}
      type="button"
      onClick={() => setMarket(item)}
      className={`rounded px-1.5 py-0.5 ${market === item ? 'bg-muted font-medium' : 'text-muted-foreground'}`}
      aria-pressed={market === item}
    >{item === 'cn' ? (zh ? 'A股' : 'CN') : (zh ? '美股' : 'US')}</button>)}
  </div>
  if (!data) return <div className="flex items-center gap-2 p-2 text-sm text-muted-foreground">
    {picker}
    <button type="button" disabled={isPending} onClick={() => void refetch()}>
      {isPending ? (zh ? `正在读取${label}筛选…` : `Loading ${label} screen…`) : (zh ? `${label}筛选暂不可用，点击重试` : `${label} screen unavailable. Retry`)}
    </button>
  </div>
  const { metrics: m, fetch_stats: stats, top_candidates: rows, top_trend_watch: trends = [] } = data
  const top10Trends = trends.slice(0, 10)
  return (
    <details className="max-h-[42dvh] min-w-0 basis-full overflow-auto overscroll-contain break-words border-t border-border pt-2 text-sm">
      <summary className="cursor-pointer font-medium">
        {zh ? `${label} Wyckoff 收盘筛选` : `${label} Wyckoff close`} · {stats.as_of} · {zh ? '报价' : 'Quotes'} {data.quote_count}/{data.universe_symbol_count} · {zh ? '买点' : 'Hits'} {rows.length} · {zh ? '趋势观察' : 'Trend'} {top10Trends.length}
        {stats.missing_quotes > 0 && <span className="ml-2 text-amber-700 dark:text-amber-300">{zh ? '部分覆盖' : 'Partial coverage'}</span>}
      </summary>
      <div className="my-2 flex flex-wrap items-center justify-between gap-2">
        {picker}
        <div className="flex gap-1 text-xs">
          <button type="button" onClick={() => setTab('candidates')} className={`rounded px-2 py-0.5 ${tab === 'candidates' ? 'bg-primary text-primary-foreground' : 'bg-muted text-muted-foreground'}`}>
            {zh ? `买点确认 (${rows.length})` : `Candidates (${rows.length})`}
          </button>
          <button type="button" onClick={() => setTab('trend')} className={`rounded px-2 py-0.5 ${tab === 'trend' ? 'bg-primary text-primary-foreground' : 'bg-muted text-muted-foreground'}`}>
            {zh ? `趋势观察池 Top ${top10Trends.length}` : `Trend Watch (${top10Trends.length})`}
          </button>
        </div>
      </div>
      <p className="my-1.5 text-xs text-muted-foreground">
        {m.benchmark_symbol} · {zh ? '日线可用' : 'Valid histories'} {data.fetched_count}/{data.selected_count} · L1 {m.layer1} · L2 {m.layer2} · L3 {m.layer3} · {zh ? '触发' : 'Hits'} {m.total_hits}
        {' · '}{zh ? '行业覆盖' : 'Sector coverage'} {m.sector_coverage}/{m.layer2}
      </p>
      {tab === 'candidates' ? (
        <>
          <p className="text-xs text-muted-foreground">{zh ? `展示 ${rows.length} 只买点确认候选（点击代码可跳转单股分析）。` : `Showing ${rows.length} research candidates.`}</p>
          <ul className="mt-1 divide-y divide-border">
          {rows.map(row => {
            const guides = (zh ? row.triggers : row.raw_triggers).map(describeTrigger).filter(Boolean)
            return (
              <li key={row.symbol} className="py-2">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <a href={`/analysis?symbol=${encodeURIComponent(row.symbol)}`} className="font-medium hover:underline">
                    <strong>{row.symbol}</strong> {zh && row.name}
                  </a>
                  <span className="text-xs font-medium text-amber-700 dark:text-amber-300">{(zh ? row.triggers : row.raw_triggers).join(' · ')}</span>
                </div>
                <div className="mt-1 flex flex-wrap gap-x-3 gap-y-0.5 text-xs text-muted-foreground tabular-nums">
                  {row.latest_close != null && <span>收盘 {row.latest_close.toFixed(2)}</span>}
                  {row.support_level != null && <span>支撑 {row.support_level.toFixed(2)}</span>}
                  {row.bias_20 != null && <span>MA20乖离 {row.bias_20 >= 0 ? '+' : ''}{row.bias_20.toFixed(1)}%</span>}
                  {row.rs_10 != null && <span>10日相对强度 {row.rs_10 >= 0 ? '+' : ''}{row.rs_10.toFixed(1)}%</span>}
                  {row.avg_amount_20_yi != null && <span>20日均额 {row.avg_amount_20_yi.toFixed(2)}亿</span>}
                  {row.springboard_grade && <span>起跳板 {row.springboard_grade}</span>}
                </div>
                <TagPills tags={row.tags} />
                {zh && guides[0] && (
                  <p className="mt-1 text-xs leading-5 text-muted-foreground">
                    <span className="font-medium text-foreground">形态解读：</span>{guides[0].plain}
                  </p>
                )}
              </li>
            )
          })}
          {!rows.length && <li className="py-2 text-xs text-muted-foreground">{zh ? '本期无买点确认候选，可切换右侧「趋势观察池」查看强趋势背景标的。' : 'No confirmed candidates.'}</li>}
        </ul>
        </>
      ) : (
        <ul className="mt-1 divide-y divide-border">
          {top10Trends.map((t, idx) => (
            <li key={t.code} className="py-2">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <a href={`/analysis?symbol=${encodeURIComponent(t.code)}`} className="font-medium hover:underline">
                  <span className="mr-1.5 text-xs text-muted-foreground">#{idx + 1}</span>
                  <strong>{t.code}</strong> {t.name ?? ''}
                </a>
                <span className={`rounded px-1.5 py-0.5 text-[11px] font-medium ${t.risk === '短线过热' ? 'bg-amber-500/15 text-amber-700 dark:text-amber-300' : 'bg-emerald-500/15 text-emerald-700 dark:text-emerald-300'}`}>
                  {t.risk || '趋势观察'} {t.score != null ? `· ${t.score.toFixed(2)}` : ''}
                </span>
              </div>
              <div className="mt-1 flex flex-wrap gap-x-3 gap-y-0.5 text-xs text-muted-foreground tabular-nums">
                {t.ret20 != null && <span>20日 {t.ret20 >= 0 ? '+' : ''}{t.ret20.toFixed(1)}%</span>}
                {t.ret60 != null && <span>60日 {t.ret60 >= 0 ? '+' : ''}{t.ret60.toFixed(1)}%</span>}
                {t.ret120 != null && <span>120日 {t.ret120 >= 0 ? '+' : ''}{t.ret120.toFixed(1)}%</span>}
                {t.vol_ratio_5_20 != null && <span>量比 {t.vol_ratio_5_20.toFixed(2)}</span>}
                {t.sector && <span>行业 {t.sector}</span>}
              </div>
              <TagPills tags={t.tags} />
            </li>
          ))}
          {!top10Trends.length && <li className="py-2 text-xs text-muted-foreground">{zh ? '本期暂无趋势观察池数据。' : 'No trend watch items.'}</li>}
        </ul>
      )}
    </details>
  )
}
