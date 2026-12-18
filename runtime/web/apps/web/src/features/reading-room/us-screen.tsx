import { useQuery } from '@tanstack/react-query'
import { usScreen } from '@wyckoff/shared'
import { usePreferences } from '@/lib/preferences'

export function UsScreen({ token, userId }: { token: string; userId: string }) {
  const zh = usePreferences().locale === 'zh-CN'
  const { data, isPending, refetch } = useQuery({
    queryKey: ['us-screen', userId], staleTime: 60_000, retry: false,
    queryFn: async ({ signal }) => {
      const res = await fetch('/api/market/us-screen', { signal, headers: { Authorization: `Bearer ${token}` } })
      if (!res.ok) throw new Error('Screen unavailable')
      return usScreen.parse(await res.json())
    },
  })
  if (!data) return <button type="button" className="p-2 text-sm text-muted-foreground" disabled={isPending} onClick={() => void refetch()}>
    {isPending ? (zh ? '正在读取美股筛选…' : 'Loading US screen…') : (zh ? '美股筛选暂不可用，点击重试' : 'US screen unavailable. Retry')}
  </button>
  const { metrics: m, fetch_stats: stats, top_candidates: rows } = data
  return (
    <details className="max-h-[36vh] basis-full overflow-auto border-t border-border pt-2 text-sm">
      <summary className="cursor-pointer font-medium">
        {zh ? '美股 Wyckoff 收盘筛选' : 'US Wyckoff close'} · {stats.as_of} · {zh ? '报价' : 'Quotes'} {data.quote_count}/{data.universe_symbol_count}
        {stats.missing_quotes > 0 && <span className="ml-2 text-amber-700 dark:text-amber-300">{zh ? '部分覆盖' : 'Partial coverage'}</span>}
      </summary>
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
