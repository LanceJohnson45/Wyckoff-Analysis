import { z } from 'zod'

const count = z.number().int().nonnegative()

const candidate = z.object({
  symbol: z.string(), name: z.string(), triggers: z.array(z.string()), raw_triggers: z.array(z.string()),
})
// 内部工具可以多读排序分与入场质量；HTTP 投影只给公开字段，别把研究用的打分漏出去。
const detailedCandidate = candidate.extend({
  score: z.number().optional(), priority_score: z.number().optional(),
  entry_quality_tag: z.string().nullable().optional(), latest_close: z.number().nullable().optional(),
})
export const benchmarks = z.record(z.array(z.object({ date: z.string().date(), close: z.number().positive() })).max(2))
const price = z.number().positive().nullable()
export const usReview = z.object({
  dates: z.array(z.string().date()).max(30), asOf: z.string().date(), through: z.string().date().nullable(),
  sessions: count.max(5).nullable(), benchmark: z.string(),
  rows: z.array(candidate.extend({ initial: price, last: price })).max(100),
})

// 只有本地报告的公开投影可以离开服务器。A 股与美股共用同一份报告形态，
// 市场靠 market 字段区分，读取端必须核对它和请求的市场一致。
export const usScreen = z.object({
  ok: z.literal(true), market: z.enum(['us', 'cn']), label: z.string().optional(),
  universe_symbol_count: count.positive(), quote_count: count, selected_count: count, fetched_count: count,
  fetch_stats: z.object({ as_of: z.string().date(), source: z.literal('postgresql'), missing_quotes: count }),
  metrics: z.object({
    layer1: count, layer2: count, layer3: count, total_hits: count,
    benchmark_symbol: z.string(), sector_coverage: count,
  }),
  top_candidates: z.array(candidate).max(100),
})

/** 服务端读盘室工具用的完整报告；只在进程内流转，不挂在 HTTP 上。 */
export const screenReportDetail = usScreen.extend({ top_candidates: z.array(detailedCandidate).max(100) })

export const screenReport = usScreen
export const cnScreen = usScreen

export type ScreenMarket = 'cn' | 'us'
export type ScreenReportPayload = z.infer<typeof screenReportDetail>
