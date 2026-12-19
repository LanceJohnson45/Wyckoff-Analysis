import { useState } from 'react'
import { useMarketReport } from '@/lib/use-market-report'
import { screenReport, type ScreenMarket } from '@wyckoff/shared'
import { usePreferences } from '@/lib/preferences'

export function UsScreen() {
  const zh = usePreferences().locale === 'zh-CN'
  const [market, setMarket] = useState<ScreenMarket>('cn')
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
  const { metrics: m, fetch_stats: stats, top_candidates: rows } = data
  return (
    <details className="max-h-[36dvh] min-w-0 basis-full overflow-auto overscroll-contain break-words border-t border-border pt-2 text-sm">
      <summary className="cursor-pointer font-medium">
        {zh ? `${label} Wyckoff 收盘筛选` : `${label} Wyckoff close`} · {stats.as_of} · {zh ? '报价' : 'Quotes'} {data.quote_count}/{data.universe_symbol_count}
        {stats.missing_quotes > 0 && <span className="ml-2 text-amber-700 dark:text-amber-300">{zh ? '部分覆盖' : 'Partial coverage'}</span>}
      </summary>
      <div className="my-2 flex items-center gap-2">{picker}</div>
      <p className="my-2 text-muted-foreground">
        {m.benchmark_symbol} · {zh ? '日线可用' : 'Valid histories'} {data.fetched_count}/{data.selected_count} · L1 {m.layer1} · L2 {m.layer2} · L3 {m.layer3} · {zh ? '触发' : 'Hits'} {m.total_hits}
        {' · '}{zh ? '行业覆盖' : 'Sector coverage'} {m.sector_coverage}/{m.layer2}
      </p>
      <p>{zh ? `展示 ${rows.length} 只研究候选（最多 100 只），仅供复盘。` : `Showing ${rows.length} research candidates (up to 100).`}</p>
      <ul className="mt-1 divide-y divide-border">
        {rows.map(row => <li key={row.symbol} className="flex flex-wrap justify-between gap-2 py-1.5">
          <span><strong>{row.symbol}</strong> {zh && row.name}</span>
          <span className="text-muted-foreground">{(zh ? row.triggers : row.raw_triggers).join(' · ')}</span>
        </li>)}
      </ul>
    </details>
  )
}
