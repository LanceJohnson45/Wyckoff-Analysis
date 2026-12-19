import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { BookOpen } from 'lucide-react'
import { supabase } from '@/lib/supabase'
import { useAuthStore } from '@/stores/auth'
import { usePreferences } from '@/lib/preferences'
import { WyckoffLoading } from '@/components/loading'
import { requestShadowLedger } from '@/lib/shadow-ledger-api'
import { shadowCopy } from './copy'
import { ShadowLedgerPanel } from './ledger-panel'
import { ShadowShowcasePanel } from './showcase-panel'

export function ShadowLedgerPage() {
  const { locale } = usePreferences()
  const copy = shadowCopy(locale)
  const [market, setMarket] = useState<'cn' | 'us'>('cn')
  const query = useShadowLedger(market)
  const [selectedAsOf, setSelectedAsOf] = useState<string | null>(null)
  const switchMarket = (next: 'cn' | 'us') => {
    setMarket(next)
    setSelectedAsOf(null)
  }
  if (query.isLoading) return <WyckoffLoading />
  if (query.isError || !query.data) {
    return (
      <div className="mx-auto max-w-3xl p-6">
        <div className="flex items-center justify-between gap-3">
          <h1 className="text-xl font-semibold">{copy.title}</h1>
          <ShadowMarketSwitch market={market} onChange={switchMarket} />
        </div>
        <p className="mt-3 text-sm text-destructive">
          {query.error instanceof Error ? query.error.message : copy.empty}
        </p>
      </div>
    )
  }
  const payload = query.data
  const selected = selectedAsOf || payload.asOf
  const marketRuleNote = market === 'us'
    ? '美股独立影子账户（USD $100,000）：常规盘 RTH 日线驱动、1 股起买、支持 T+0 当日止损、隔夜跳空跌穿按开盘价真实成交、次日开盘跳空超 +4% 放弃追高。'
    : 'A 股独立影子账户（CNY ¥100,000）：次日开盘按 100 股一手成交、T+1 约束、扣除双边费率 ~0.202%。'
  return (
    <div className="mx-auto flex max-w-6xl flex-col gap-6 p-6">
      <header className="border-b border-border pb-5">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div className="flex flex-wrap items-center gap-3">
            <span className="flex h-10 w-10 items-center justify-center rounded-lg bg-primary/10 text-primary">
              <BookOpen size={20} />
            </span>
            <div className="min-w-0">
              <h1 className="text-xl font-semibold">{copy.title}</h1>
              <p className="mt-1 text-sm text-muted-foreground">{copy.subtitle}</p>
            </div>
            <span className="rounded-full bg-muted px-2.5 py-1 text-xs font-medium">
              {payload.tier === 'full' ? copy.fullBadge : copy.showcaseBadge}
            </span>
          </div>
          <ShadowMarketSwitch market={market} onChange={switchMarket} />
        </div>
        <p className="mt-4 text-xs leading-5 text-muted-foreground">{marketRuleNote}</p>
        <p className="mt-1 text-xs leading-5 text-muted-foreground">{payload.disclaimer || copy.disclaimer}</p>
      </header>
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

function ShadowMarketSwitch({ market, onChange }: { market: 'cn' | 'us'; onChange: (m: 'cn' | 'us') => void }) {
  return (
    <div className="inline-flex rounded-lg border border-border bg-muted/40 p-0.5 text-xs">
      {([['cn', 'A股'], ['us', '美股']] as const).map(([key, label]) => (
        <button
          key={key}
          type="button"
          onClick={() => onChange(key)}
          className={`rounded-md px-3 py-1.5 font-medium transition-colors ${
            market === key ? 'bg-background text-foreground shadow-sm' : 'text-muted-foreground hover:text-foreground'
          }`}
        >
          {label}
        </button>
      ))}
    </div>
  )
}

function useShadowLedger(market: 'cn' | 'us') {
  const userId = useAuthStore((state) => state.user?.id)
  return useQuery({
    queryKey: ['shadow-ledger', market, userId || 'guest'],
    enabled: Boolean(userId) || import.meta.env.VITE_MARKET_SOURCE !== 'postgresql',
    queryFn: async () => {
      const { data: { session } } = await supabase.auth.getSession()
      return requestShadowLedger(session?.access_token, undefined, fetch, undefined, market)
    },
  })
}
