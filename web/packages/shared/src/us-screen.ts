import { z } from 'zod'

const count = z.number().int().nonnegative()

const stockTags = z.object({
  industry: z.string().optional(),
  industrySw: z.string().optional(),
  concepts: z.array(z.string()).default([]),
  indexFunds: z.array(z.string()).default([]),
})

const candidate = z.object({
  symbol: z.string(),
  name: z.string(),
  triggers: z.array(z.string()),
  raw_triggers: z.array(z.string()),
  latest_close: z.number().nullable().optional(),
  support_level: z.number().nullable().optional(),
  bias_20: z.number().nullable().optional(),
  bias_200: z.number().nullable().optional(),
  rs_10: z.number().nullable().optional(),
  min_vol_ratio_5d: z.number().nullable().optional(),
  avg_amount_20_yi: z.number().nullable().optional(),
  springboard_grade: z.string().nullable().optional(),
  springboard_touch_count: z.number().nullable().optional(),
  entry_quality_tag: z.string().nullable().optional(),
  entry_quality_score: z.number().nullable().optional(),
  entry_quality_grade: z.string().nullable().optional(),
  entry_risk_flags: z.string().nullable().optional(),
  actionable: z.boolean().optional(),
  action_label: z.string().nullable().optional(),
  tags: stockTags.optional(),
})

const trendWatchItem = z.object({
  code: z.string(),
  name: z.string().optional(),
  sector: z.string().optional(),
  ret20: z.number().optional(),
  ret60: z.number().optional(),
  ret120: z.number().optional(),
  vol_ratio_5_20: z.number().optional(),
  bias200_pct: z.number().optional(),
  score: z.number().optional(),
  risk: z.string().optional(),
  reason: z.string().optional(),
  tags: stockTags.optional(),
})

// 内部工具可以多读排序分与入场质量
const detailedCandidate = candidate.extend({
  score: z.number().optional(), priority_score: z.number().optional(),
})
export const benchmarks = z.record(z.array(z.object({ date: z.string().date(), close: z.number().positive() })).max(2))
const price = z.number().positive().nullable()
export const usReview = z.object({
  dates: z.array(z.string().date()).max(30), asOf: z.string().date(), through: z.string().date().nullable(),
  sessions: count.max(5).nullable(), benchmark: z.string(),
  rows: z.array(candidate.extend({ initial: price, last: price })).max(100),
})

const regimeGate = z.object({
  allowed: z.boolean(),
  benchmark: z.string(),
  close: z.number().optional(),
  ma20: z.number().optional(),
  ma20_slope_pct: z.number().optional(),
  label: z.string(),
})

const martinCandidate = z.object({
  symbol: z.string(),
  name: z.string().optional(),
  date: z.string().optional(),
  branches: z.array(z.string()).default([]),
  score: z.number(),
  close: z.number(),
  trigger_high: z.number(),
  stop_low: z.number(),
  stop_dist_pct: z.number(),
  support_kind: z.string().optional(),
  support_price: z.number().optional(),
  adr_20: z.number().optional(),
  rs_20: z.number().nullable().optional(),
  contraction: z.boolean().optional(),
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
  top_trend_watch: z.array(trendWatchItem).max(100).optional().default([]),
  regime_gate: regimeGate.optional(),
  martin_candidates: z.array(martinCandidate).max(50).optional().default([]),
})

/** 服务端读盘室工具用的完整报告；只在进程内流转，不挂在 HTTP 上。 */
export const screenReportDetail = usScreen.extend({ top_candidates: z.array(detailedCandidate).max(100) })

export const screenReport = usScreen
export const cnScreen = usScreen

export type ScreenMarket = 'cn' | 'us'
export type ScreenReportPayload = z.infer<typeof screenReportDetail>
