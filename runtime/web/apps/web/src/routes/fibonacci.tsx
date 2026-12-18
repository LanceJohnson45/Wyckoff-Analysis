import { Loader2 } from 'lucide-react'
import { StockSearchBox, useStockSearch } from '@/components/stock-search-box'
import { FibChartPanel } from '@/features/fib-drawing/fib-chart-panel'
import { FibPresetBar } from '@/features/fib-drawing/fib-preset-bar'
import { useFibGenerate } from '@/features/fib-drawing/use-fib-generate'
import { FIB_DATABASE_LIMIT } from '@/lib/fib-drawing'
import { databaseMarket } from '@/lib/kline'
import { usePreferences } from '@/lib/preferences'

export function FibonacciPage() {
  const { t, theme, locale } = usePreferences()
  const zh = locale === 'zh-CN'
  const placeholder = zh ? 'A股或美股，如 600519、BRK.B' : 'A-share or US ticker, e.g. 600519, BRK.B'
  const search = useStockSearch('analysis')
  const drawing = useFibGenerate(search)
  const disabled = drawing.loading || !search.symbol.trim()

  return (
    <div className="flex h-full min-h-0 min-w-0 flex-col overflow-y-auto px-3 py-3 pb-8 sm:px-6 sm:py-5">
      <div className="shrink-0 border-b border-border/70 pb-4">
        <h1 className="mb-4 text-xl font-semibold">{t('fib.title')}</h1>
        <div className="flex flex-wrap items-end gap-3">
          <div className="w-full min-w-0 sm:flex-1 lg:max-w-3xl [&>div]:min-w-0">
            <StockSearchBox
              search={search}
              onSubmit={() => void drawing.generate()}
              onClearError={drawing.clearError}
              placeholder={databaseMarket ? placeholder : t('fib.searchPlaceholder')}
              listboxId="fib-stock-search"
            />
          </div>
          <button
            type="button"
            onClick={() => void drawing.generate()}
            disabled={disabled}
            className="flex h-10 w-full shrink-0 items-center justify-center gap-2 rounded-lg bg-primary px-4 text-sm font-medium text-primary-foreground disabled:opacity-50 sm:w-auto"
          >
            {drawing.loading && <Loader2 size={16} className="animate-spin" />}
            {drawing.loading ? t('fib.generating') : t('fib.generate')}
          </button>
        </div>
        <div className="mt-3">
          <FibPresetBar preset={drawing.preset} onChange={drawing.selectPreset} />
        </div>
        {databaseMarket && drawing.preset === 'y3' && (
          <p className="mt-2 text-xs text-muted-foreground">
            {zh ? `最多读取 ${FIB_DATABASE_LIMIT} 根日线，可能不足三年。画线以实际数据区间为准。`
              : `Up to ${FIB_DATABASE_LIMIT} daily bars. Levels use the available dates, which may cover less than three years.`}
          </p>
        )}
        {drawing.error && (
          <div className="mt-3 rounded-lg bg-red-50 px-4 py-2.5 text-sm text-red-700 dark:bg-red-500/10 dark:text-red-200">
            {drawing.error}
          </div>
        )}
      </div>
      <FibChartPanel view={drawing.view} loading={drawing.loading} theme={theme} />
    </div>
  )
}
