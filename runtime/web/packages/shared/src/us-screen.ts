import { z } from 'zod'

const count = z.number().int().nonnegative()

// Only the public projection of the local report can leave the server.
export const usScreen = z.object({
  ok: z.literal(true), market: z.literal('us'),
  universe_symbol_count: count.positive(), quote_count: count, selected_count: count, fetched_count: count,
  fetch_stats: z.object({ as_of: z.string().date(), source: z.literal('postgresql'), missing_quotes: count }),
  metrics: z.object({
    layer1: count, layer2: count, layer3: count, total_hits: count,
    benchmark_symbol: z.string(), sector_coverage: count,
  }),
  top_candidates: z.array(z.object({
    symbol: z.string(), name: z.string(), triggers: z.array(z.string()), raw_triggers: z.array(z.string()),
  })).max(100),
})
