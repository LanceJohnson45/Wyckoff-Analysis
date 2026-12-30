import { serve } from '@hono/node-server'
import { readFileSync } from 'node:fs'
import { env } from 'node:process'
import { app, type Env } from './index'
import { createMarketReader } from './services/market-reader'
import { marketRoutes, readPatternReview, readScreenReport } from './routes/market'
import { dailyNewsRoutes } from './routes/daily-news'
import { kplRoutes } from './routes/kpl'
import { newsEventsRoutes } from './routes/news-events'
import { systemHealthRoutes } from './routes/system-health'
import { publicModelFetch } from './services/public-model-fetch'
import { reportRoutes } from './routes/model-report'

app.route('/api/reports', reportRoutes)

app.route('/api/market', marketRoutes)
app.route('/api/news-events', newsEventsRoutes)
app.route('/api/daily-news', dailyNewsRoutes)
app.route('/api/kpl', kplRoutes)
app.route('/api/system-health', systemHealthRoutes)

const dsn = env.CREDENTIALS_DIRECTORY
  ? readFileSync(`${env.CREDENTIALS_DIRECTORY}/wyckoff-market.dsn`, 'utf8').trim()
  : env.WYCKOFF_MARKET_DSN
if (!dsn) throw new Error('缺少只读行情连接配置')
const market = createMarketReader(dsn)
const bindings: Env = {
  MARKET: market,
  WYCKOFF_MARKET_DSN: dsn,
  SCREEN_REPORT: readScreenReport,
  PATTERN_REVIEW: (m) => readPatternReview(m, market),
  MODEL_FETCH: publicModelFetch,
  OWNER_USER_ID: env.OWNER_USER_ID?.trim(),
  SUPABASE_URL: env.SUPABASE_URL,
  SUPABASE_ANON_KEY: env.SUPABASE_ANON_KEY,
  CHAT_TOOL_APPROVAL_SECRET: env.CHAT_TOOL_APPROVAL_SECRET,
  AGENT_SERVICE_URL: env.AGENT_SERVICE_URL,
  AGENT_SERVICE_TOKEN: env.AGENT_SERVICE_TOKEN,
  AGENT_TOOLS_USERS: env.OWNER_USER_ID,
  AGENT_LANE_USERS: env.OWNER_USER_ID,
  AGENT_SANDBOX_ENABLED: 'false',
  PORTFOLIO_HKD_CNY_RATE: env.PORTFOLIO_HKD_CNY_RATE,
  PORTFOLIO_USD_CNY_RATE: env.PORTFOLIO_USD_CNY_RATE,
  GH_WORKFLOW_SCHEDULER_DISABLED: 'true',
}

serve({
  hostname: '127.0.0.1', port: Number(env.PORT || 18095),
  async fetch(request) {
    const path = new URL(request.url).pathname
    if (path === '/internal/market-health') {
      try {
        const bars = await market(['SPY.US', 'QQQ.US', 'IWM.US'], 1, true)
        const dates = Object.fromEntries(Object.entries(bars).map(([s, rows]) => [s, rows[0]?.date ?? null]))
        return Response.json({ dates }, { status: Object.values(dates).every(Boolean) ? 200 : 503 })
      } catch (error) {
        const code = error instanceof Error && 'code' in error ? String(error.code) : 'UNKNOWN'
        console.error('market-health', error instanceof Error ? error.name : 'Error', /^[A-Z0-9_]{3,30}$/.test(code) ? code : 'UNKNOWN')
        return Response.json({ error: '行情库不可用' }, { status: 503 })
      }
    }
    if (!request.headers.get('Authorization')?.startsWith('Bearer ')) return new Response(null, { status: 401 })
    if (!bindings.OWNER_USER_ID || !bindings.SUPABASE_URL || !bindings.SUPABASE_ANON_KEY || (bindings.CHAT_TOOL_APPROVAL_SECRET?.trim().length ?? 0) < 32) {
      return new Response(null, { status: 503 })
    }
    return app.fetch(request, bindings)
  },
})
