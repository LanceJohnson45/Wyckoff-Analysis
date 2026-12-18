import { useRef, useState } from 'react'
import type { StockSearchController } from '@/components/stock-search-box'
import { buildFibChartView, type FibChartView, type FibPreset } from '@/lib/fib-drawing'
import { databaseMarket } from '@/lib/kline'
import { usePreferences, type TranslationKey } from '@/lib/preferences'

const REASON_KEY = {
  unsupported: 'fib.needAshare',
  short: 'fib.needBars',
  fetch: 'fib.fetchFailed',
} as const satisfies Record<string, TranslationKey>

export function useFibGenerate(search: StockSearchController) {
  const { t, locale } = usePreferences()
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState('')
  const [preset, setPreset] = useState<FibPreset>('d120')
  const [view, setView] = useState<FibChartView | null>(null)
  const request = useRef(0)

  async function generate(nextPreset = preset) {
    const raw = search.symbol.trim()
    if (!raw) {
      setError(t('fib.needSymbol'))
      return
    }
    const id = ++request.current
    setLoading(true)
    setError('')
    const result = await buildFibChartView(raw, search.selectedStock, nextPreset)
    if (request.current !== id) return
    setLoading(false)
    if (!result.ok) {
      setView(null)
      const zh = locale === 'zh-CN'
      if (databaseMarket && result.reason === 'unsupported') {
        setError(zh ? '请输入 A 股或美股代码，如 600519、BRK.B' : 'Enter an A-share or US ticker, e.g. 600519 or BRK.B.')
      } else if (databaseMarket && result.reason === 'short') {
        setError(zh ? '行情库中该区间有效日线不足，无法画线。请切换区间或股票。' : 'Insufficient daily data. Try another window or symbol.')
      } else {
        setError(t(REASON_KEY[result.reason]))
      }
      return
    }
    setView(result.view)
  }

  function selectPreset(next: FibPreset) {
    setPreset(next)
    if (next !== preset && (view || loading || error)) void generate(next)
  }

  return { loading, error, view, preset, generate, selectPreset, clearError: () => setError('') }
}
