import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { renderToStaticMarkup } from 'react-dom/server'
import { expect, it, vi } from 'vitest'
import { UsScreen } from './us-screen'

vi.mock('@/lib/preferences', () => ({ usePreferences: () => ({ locale: 'zh-CN' }) }))

vi.mock('@/stores/auth', () => ({ useAuthStore: () => ({ user: { id: 'owner' }, access_token: 'private-session' }) }))

it('distinguishes partial coverage and multiple triggers on one stock', () => {
  const client = new QueryClient()
  client.setQueryData(['market-report', 'owner', 'cn-screen'], {
    ok: true, market: 'cn',
    universe_symbol_count: 50, quote_count: 25, selected_count: 20, fetched_count: 19,
    fetch_stats: { as_of: '2026-12-16', source: 'postgresql', missing_quotes: 25 },
    metrics: { benchmark_symbol: '000300.SH', layer1: 15, layer2: 12, layer3: 12, total_hits: 2, sector_coverage: 0 },
    top_candidates: [{ symbol: '600519', name: '贵州茅台', triggers: ['SOS', 'EVR'] }],
  })
  const html = renderToStaticMarkup(<QueryClientProvider client={client}>
    <UsScreen />
  </QueryClientProvider>)
  expect(html).toContain('A股 Wyckoff 收盘筛选')
  expect(html).toContain('2026-12-16')
  expect(html).toContain('报价 25/50')
  expect(html).toContain('部分覆盖')
  expect(html).toContain('行业覆盖 0/12')
  expect(html).toContain('触发 2')
  expect(html).toContain('展示 1 只')
  expect(html).toContain('SOS · EVR')
  expect(html).not.toContain('private-session')
  client.clear()
})
