import { useState } from 'react'
import { Link } from 'react-router'
import { usReview, type ScreenMarket } from '@wyckoff/shared'
import { formatSignedPercent } from '@/lib/format'
import { usePreferences } from '@/lib/preferences'
import { useMarketReport } from '@/lib/use-market-report'
import { describeTrigger } from './wyckoff-trigger-guide'

type Review = ReturnType<typeof usReview.parse>
type Row = Review['rows'][number]

function change(row: Row, sessions: number | null) {
  return sessions && row.initial && row.last ? (row.last / row.initial - 1) * 100 : null
}

function triggerGroups(data: Review, zh: boolean) {
  const groups = new Map<string, { count: number; priced: number; total: number; rows: Row[] }>()
  for (const row of data.rows) {
    const pct = change(row, data.sessions)
    for (const label of new Set(zh ? row.triggers : row.raw_triggers)) {
      const group = groups.get(label) ?? { count: 0, priced: 0, total: 0, rows: [] }
      group.count++
      group.rows.push(row)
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

function CandidateMeta({ row, zh }: { row: Row; zh: boolean }) {
  const tags = row.tags
  const industry = [tags?.industry, tags?.industrySw].filter(Boolean).join(' / ')
  const concepts = (tags?.concepts ?? []).slice(0, 5)
  const funds = (tags?.indexFunds ?? []).slice(0, 3)
  return (
    <div className="mt-1 space-y-1">
      <div className="flex flex-wrap gap-x-3 gap-y-0.5 text-xs text-muted-foreground tabular-nums">
        {row.support_level != null && <span>{zh ? '参考支撑' : 'Support'} {row.support_level.toFixed(2)}</span>}
        {row.bias_20 != null && <span>MA20乖离 {row.bias_20 >= 0 ? '+' : ''}{row.bias_20.toFixed(1)}%</span>}
        {row.bias_200 != null && <span>MA200乖离 {row.bias_200 >= 0 ? '+' : ''}{row.bias_200.toFixed(1)}%</span>}
        {row.rs_10 != null && <span>{zh ? '10日相对强度' : 'RS10'} {row.rs_10 >= 0 ? '+' : ''}{row.rs_10.toFixed(1)}%</span>}
        {row.min_vol_ratio_5d != null && <span>{zh ? '5日量比' : 'Vol5'} {row.min_vol_ratio_5d.toFixed(2)}</span>}
        {row.avg_amount_20_yi != null && <span>{zh ? '20日均额' : 'Amt20'} {row.avg_amount_20_yi.toFixed(2)}亿</span>}
        {row.springboard_grade && <span>{zh ? '起跳板' : 'SB'} {row.springboard_grade}{row.springboard_touch_count ? `(触底${row.springboard_touch_count}次)` : ''}</span>}
      </div>
      {(industry || concepts.length > 0 || funds.length > 0) && (
        <div className="flex flex-wrap gap-1 text-[11px]">
          {industry && <span className="rounded bg-blue-500/10 px-1.5 py-0.5 text-blue-700 dark:text-blue-300">{industry}</span>}
          {concepts.map((c) => <span key={c} className="rounded bg-muted px-1.5 py-0.5 text-muted-foreground">{c}</span>)}
          {funds.map((f) => <span key={f} className="rounded bg-emerald-500/10 px-1.5 py-0.5 text-emerald-700 dark:text-emerald-300">{f}</span>)}
        </div>
      )}
    </div>
  )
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
  const rows = data.rows.filter(row => `${row.symbol} ${row.name} ${row.tags?.industry ?? ''} ${(row.tags?.concepts ?? []).join(' ')}`.toLowerCase().includes(search.trim().toLowerCase()))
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
      ? '按收盘报告前 100 只复盘，显示入选收盘至第 5 个基准交易日的价格变化。点击股票代码可直接跳转单股分析查看 K 线与基本面。'
      : 'Top 100 per screen. Close changes through the fifth benchmark session or the latest earlier session.'}</p>
    {grouped ? <>
      <p className="mb-3 text-xs text-muted-foreground">{zh ? '每个信号分别计数并附带威科夫形态白话解读及入选标的详情，方便新手对照 K 线复盘。' : 'Groups overlap. Includes Wyckoff explanation and matched symbols.'}</p>
      <div className="flex justify-between gap-2 bg-muted p-3 text-xs"><span>{zh ? '触发信号与形态解读' : 'Trigger'}</span><span>{zh ? '有效 / 入选 · 平均涨跌' : 'Priced / total · avg'}</span></div>
      {triggerGroups(data, zh).map(([label_, group]) => {
        const guide = describeTrigger(label_)
        return (
          <div key={label_} className="border-b border-border p-3">
            <div className="flex justify-between gap-2 font-medium">
              <span>{label_}</span>
              <span className="shrink-0 tabular-nums">{group.priced} / {group.count} · {formatSignedPercent(group.priced ? group.total / group.priced : null)}</span>
            </div>
            {zh && guide && (
              <div className="mt-1.5 rounded-md bg-muted/40 px-2.5 py-2 text-xs leading-5 text-muted-foreground">
                <p><strong className="text-foreground">含义：</strong>{guide.plain}</p>
                <p className="mt-0.5"><strong className="text-foreground">怎么看：</strong>{guide.watch}</p>
              </div>
            )}
            <div className="mt-2 space-y-2 pl-2 border-l-2 border-border">
              {group.rows.map((row) => (
                <div key={row.symbol} className="text-xs">
                  <div className="flex items-center justify-between gap-2">
                    <Link to={`/analysis?symbol=${encodeURIComponent(row.symbol)}`} className="font-medium hover:underline">
                      <strong>{row.symbol}</strong> {row.name}
                    </Link>
                    <span className="tabular-nums text-muted-foreground">
                      {row.initial ?? '—'} → {row.last ?? '—'} ({formatSignedPercent(change(row, data.sessions))})
                    </span>
                  </div>
                  <CandidateMeta row={row} zh={zh} />
                </div>
              ))}
            </div>
          </div>
        )
      })}
    </> : <>
      <input className="my-2 w-full rounded-lg border border-border bg-background p-2 text-base" placeholder={zh ? '搜索代码、名称、行业或题材标签' : 'Search by ticker, name, industry or concept'} value={search} onChange={e => setSearch(e.target.value)} />
      {rows.map(row => {
        const guides = (zh ? row.triggers : row.raw_triggers).map(describeTrigger).filter(Boolean)
        return (
          <div key={row.symbol} className="flex items-start justify-between gap-3 border-b border-border py-3">
            <div className="min-w-0 flex-1 break-words">
              <Link to={`/analysis?symbol=${encodeURIComponent(row.symbol)}`} className="font-medium hover:underline">
                <strong>{row.symbol}</strong> {row.name}
              </Link>
              <p className="mt-0.5 text-xs font-medium text-amber-700 dark:text-amber-300">{(zh ? row.triggers : row.raw_triggers).join(' · ')}</p>
              <CandidateMeta row={row} zh={zh} />
              {zh && guides[0] && (
                <p className="mt-1 text-xs leading-5 text-muted-foreground">
                  <span className="font-medium text-foreground">形态解读：</span>{guides[0].plain}
                </p>
              )}
            </div>
            <div className="shrink-0 text-right tabular-nums">{formatSignedPercent(change(row, data.sessions))}<p className="text-xs text-muted-foreground">{row.initial ?? '—'} → {row.last ?? '—'}</p></div>
          </div>
        )
      })}
      {!rows.length && <p>{zh ? '无匹配候选' : 'No matches'}</p>}
    </>}
  </section>
}
