import { useState } from 'react'
import { usReview, type ScreenMarket } from '@wyckoff/shared'
import { formatSignedPercent } from '@/lib/format'
import { usePreferences } from '@/lib/preferences'
import { useMarketReport } from '@/lib/use-market-report'

type Review = ReturnType<typeof usReview.parse>
type Row = Review['rows'][number]

function change(row: Row, sessions: number | null) {
  return sessions && row.initial && row.last ? (row.last / row.initial - 1) * 100 : null
}

function triggerGroups(data: Review, zh: boolean) {
  const groups = new Map<string, { count: number; priced: number; total: number }>()
  for (const row of data.rows) {
    const pct = change(row, data.sessions)
    for (const label of new Set(zh ? row.triggers : row.raw_triggers)) {
      const group = groups.get(label) ?? { count: 0, priced: 0, total: 0 }
      group.count++
      if (pct !== null) { group.priced++; group.total += pct }
      groups.set(label, group)
    }
  }
  return [...groups].sort((a, b) => b[1].count - a[1].count)
}

function reviewPath(market: ScreenMarket, date: string) {
  const query = date ? `&date=${encodeURIComponent(date)}` : ''
  return `review?market=${market}${query}`
}

export default function ScreenReview({ grouped = false }: { grouped?: boolean }) {
  const zh = usePreferences().locale === 'zh-CN'
  const [market, setMarket] = useState<ScreenMarket>('cn')
  const [date, setDate] = useState('')
  const [search, setSearch] = useState('')
  const { data, isPending, isError, refetch } = useMarketReport(reviewPath(market, date), usReview.parse)
  const label = market === 'cn' ? (zh ? 'A股' : 'CN') : (zh ? '美股' : 'US')
  const title = grouped
    ? (zh ? `${label}触发信号归因` : `${label} trigger breakdown`)
    : (zh ? `${label}候选跟踪` : `${label} candidate tracking`)
  const marketPicker = <div className="flex gap-1 rounded-lg border border-border p-1 text-xs">
    {(['cn', 'us'] as const).map(item => <button
      key={item}
      type="button"
      onClick={() => { setMarket(item); setDate('') }}
      className={`rounded-md px-2 py-1 ${market === item ? 'bg-muted font-medium' : 'text-muted-foreground'}`}
      aria-pressed={market === item}
    >{item === 'cn' ? (zh ? 'A股' : 'CN') : (zh ? '美股' : 'US')}</button>)}
  </div>
  if (isError) return <div className="p-5">
    <div className="mb-3">{marketPicker}</div>
    <button onClick={() => { setDate(''); void refetch() }}>
      {zh ? `无法读取${label}复盘，点击重试最新一期` : 'Review unavailable. Retry latest'}
    </button>
  </div>
  if (isPending) return <div className="p-5">
    <div className="mb-3">{marketPicker}</div>
    <p>{zh ? '正在读取复盘…' : 'Loading…'}</p>
  </div>
  const rows = data.rows.filter(row => `${row.symbol} ${row.name}`.toLowerCase().includes(search.trim().toLowerCase()))
  return <section className="mx-auto max-w-4xl p-4 text-sm sm:p-6">
    <div className="flex flex-wrap items-center justify-between gap-3">
      <h1 className="text-xl font-semibold">{title}</h1>
      <div className="flex flex-wrap items-center gap-2">
        {marketPicker}
        <select aria-label={zh ? '筛选日期' : 'Screen date'} value={data.asOf} onChange={e => setDate(e.target.value)} className="rounded-lg border border-border bg-background p-2">
          {data.dates.map(day => <option key={day}>{day}</option>)}
        </select>
      </div>
    </div>
    <p className="mt-4 font-medium">{data.rows.length} {zh ? '只候选' : 'candidates'} · {data.benchmark} · {data.through ?? '—'} · T+{data.sessions ?? '—'}</p>
    <p className="my-2 text-xs leading-5 text-muted-foreground">{zh
      ? '按收盘报告前 100 只复盘，显示入选收盘至第 5 个基准交易日的价格变化。未满 5 日显示已过区间，当日或缺价留空。未计成本，不能当作交易收益。'
      : 'Top 100 per screen. Close changes through the fifth benchmark session or the latest earlier session. No costs or simulated fills.'}</p>
    {grouped ? <>
      <p className="mb-3 text-xs text-muted-foreground">{zh ? '每个信号分别计数，可重复归组。均值仅包含两端有报价的样本，未接入上游调权报告。' : 'Groups overlap. Averages require both prices. No upstream weighting report.'}</p>
      <div className="flex justify-between gap-2 bg-muted p-3 text-xs"><span>{zh ? '触发信号' : 'Trigger'}</span><span>{zh ? '有效 / 入选 · 平均涨跌' : 'Priced / total · avg'}</span></div>
      {triggerGroups(data, zh).map(([label_, group]) => <div key={label_} className="flex justify-between gap-2 border-b border-border p-3">
        <span>{label_}</span><span className="shrink-0 tabular-nums">{group.priced} / {group.count} · {formatSignedPercent(group.priced ? group.total / group.priced : null)}</span>
      </div>)}
    </> : <>
      <input className="my-2 w-full rounded-lg border border-border bg-background p-2 text-base" placeholder={zh ? '搜索代码或名称' : 'Search by ticker or name'} value={search} onChange={e => setSearch(e.target.value)} />
      {rows.map(row => <div key={row.symbol} className="flex items-center justify-between gap-3 border-b border-border py-3">
        <div className="min-w-0 break-words"><strong>{row.symbol}</strong> {row.name}<p className="text-xs text-muted-foreground">{(zh ? row.triggers : row.raw_triggers).join(' · ')}</p></div>
        <div className="shrink-0 text-right tabular-nums">{formatSignedPercent(change(row, data.sessions))}<p className="text-xs text-muted-foreground">{row.initial ?? '—'} → {row.last ?? '—'}</p></div>
      </div>)}
      {!rows.length && <p>{zh ? '无匹配候选' : 'No matches'}</p>}
    </>}
  </section>
}
