import { Hono } from 'hono'
import { z } from 'zod'
import { randomUUID } from 'node:crypto'
import { normalizePortfolioCode, refreshPortfolioTotalEquity, isValidBuyDt } from '@wyckoff/shared'
import { authMiddleware, createUserSupabase, type AuthContext } from '../middleware/auth'
import { isActivePlanetMember } from '../middleware/planet-membership'
import type { Env } from '../app'

type PortfolioBindings = { Bindings: Env; Variables: { auth: AuthContext } }

export const MISSING_BUY_DT_ERROR = '缺少建仓日 buy_dt，请询问用户后再写入'

export function normalizeBuyDate(value: unknown): unknown {
  if (value === '' || value == null) return null
  if (typeof value !== 'string') return value
  const text = value.trim()
  return /^\d{8}$/.test(text) ? `${text.slice(0, 4)}-${text.slice(4, 6)}-${text.slice(6)}` : text
}

const POSITION_SCHEMA = z.object({
  code: z.string().trim().min(1).max(24),
  name: z.string().trim().max(80).nullable(),
  shares: z.number().positive().finite(),
  cost_price: z.number().positive().finite(),
  buy_dt: z.preprocess(
    normalizeBuyDate,
    z.union([
      z.null(),
      z.string().refine(isValidBuyDt, { message: 'buy_dt must be a real YYYYMMDD or YYYY-MM-DD date' }),
    ]),
  ),
})

const PORTFOLIO_SCHEMA = z.object({
  free_cash: z.number().min(0).finite(),
  positions: z.array(POSITION_SCHEMA).max(100),
})

const ACCOUNT_ID_RE = /^[a-zA-Z0-9_-]{1,36}$/
const CURRENCY_SCHEMA = z.enum(['CNY', 'USD', 'HKD'])
const ACCOUNT_NAME_SCHEMA = z.object({
  name: z.string().trim().min(1).max(32),
  currency: CURRENCY_SCHEMA.optional(),
  free_cash: z.number().min(0).finite().optional(),
})
const ACCOUNT_PATCH_SCHEMA = z.object({
  name: z.string().trim().min(1).max(32).optional(),
  currency: CURRENCY_SCHEMA.optional(),
}).refine((v) => v.name !== undefined || v.currency !== undefined, { message: '缺少要更新的字段' })

export function resolvePortfolioId(userId: string, account?: string | null): string | null {
  const id = String(account || '').trim()
  if (!id || id === 'default') return `USER_LIVE:${userId}`
  if (!ACCOUNT_ID_RE.test(id)) return null
  return `USER_LIVE:${userId}:${id}`
}

function accountIdFromPortfolioId(userId: string, portfolioId: string): string {
  const prefix = `USER_LIVE:${userId}:`
  return portfolioId.startsWith(prefix) ? portfolioId.slice(prefix.length) : 'default'
}

export const portfolioRoutes = new Hono<PortfolioBindings>()

portfolioRoutes.use('*', authMiddleware)

portfolioRoutes.get('/accounts', async (c) => {
  const auth = c.get('auth')
  const supabase = createUserSupabase(c.env, auth.accessToken)
  if (!(await isActivePlanetMember(supabase, auth.userId))) return c.json({ error: 'Planet membership required' }, 403)
  const baseId = `USER_LIVE:${auth.userId}`
  const { data, error } = await supabase
    .from('portfolios')
    .select('portfolio_id, label, currency, free_cash, total_equity, updated_at')
    .or(`portfolio_id.eq.${baseId},portfolio_id.like.${baseId}:%`)
  if (error) return c.json({ error: error.message }, 500)
  const rows = data || []
  const hasDefault = rows.some((r) => String(r.portfolio_id) === baseId)
  const accounts = [
    ...(hasDefault ? [] : [{ id: 'default', name: '默认账户', currency: 'CNY' as const, free_cash: 0, total_equity: null, updated_at: null, is_default: true }]),
    ...rows.map((r) => {
      const pid = String(r.portfolio_id)
      const isDefault = pid === baseId
      const rawCur = String(r.currency || 'CNY').toUpperCase()
      const currency = rawCur === 'USD' || rawCur === 'HKD' ? rawCur : 'CNY'
      return {
        id: accountIdFromPortfolioId(auth.userId, pid),
        name: String(r.label || (isDefault ? '默认账户' : accountIdFromPortfolioId(auth.userId, pid))),
        currency,
        free_cash: Number(r.free_cash || 0),
        total_equity: r.total_equity == null ? null : Number(r.total_equity),
        updated_at: r.updated_at || null,
        is_default: isDefault,
      }
    }),
  ].sort((a, b) => Number(b.is_default) - Number(a.is_default))
  return c.json({ accounts })
})

portfolioRoutes.post('/accounts', async (c) => {
  const auth = c.get('auth')
  const parsed = ACCOUNT_NAME_SCHEMA.safeParse(await c.req.json().catch(() => null))
  if (!parsed.success) return c.json({ error: '账户名称无效（1-32字）' }, 400)
  const supabase = createUserSupabase(c.env, auth.accessToken)
  if (!(await isActivePlanetMember(supabase, auth.userId))) return c.json({ error: 'Planet membership required' }, 403)
  const id = randomUUID()
  const portfolioId = `USER_LIVE:${auth.userId}:${id}`
  const freeCash = parsed.data.free_cash ?? 0
  const currency = parsed.data.currency ?? 'CNY'
  const now = new Date().toISOString()
  const { error } = await supabase.from('portfolios').insert({ portfolio_id: portfolioId, label: parsed.data.name, currency, free_cash: freeCash, updated_at: now })
  if (error) return c.json({ error: error.message }, 500)
  return c.json({ account: { id, name: parsed.data.name, currency, free_cash: freeCash, total_equity: null, updated_at: now, is_default: false } }, 201)
})

portfolioRoutes.patch('/accounts/:id', async (c) => {
  const auth = c.get('auth')
  const rawId = c.req.param('id')
  const portfolioId = resolvePortfolioId(auth.userId, rawId)
  if (!portfolioId) return c.json({ error: '账户 ID 无效' }, 400)
  const parsed = ACCOUNT_PATCH_SCHEMA.safeParse(await c.req.json().catch(() => null))
  if (!parsed.success) return c.json({ error: '账户信息无效（名称1-32字，货币仅限 CNY/USD/HKD）' }, 400)
  const supabase = createUserSupabase(c.env, auth.accessToken)
  if (!(await isActivePlanetMember(supabase, auth.userId))) return c.json({ error: 'Planet membership required' }, 403)
  const patch: Record<string, unknown> = { updated_at: new Date().toISOString() }
  if (parsed.data.name !== undefined) patch.label = parsed.data.name
  if (parsed.data.currency !== undefined) patch.currency = parsed.data.currency
  const { data, error } = await supabase.from('portfolios').update(patch).eq('portfolio_id', portfolioId).select('portfolio_id')
  if (error) return c.json({ error: error.message }, 500)
  if (!(data || []).length && portfolioId === `USER_LIVE:${auth.userId}`) {
    const ins = await supabase.from('portfolios').insert({
      portfolio_id: portfolioId,
      label: parsed.data.name ?? '默认账户',
      currency: parsed.data.currency ?? 'CNY',
      free_cash: 0,
    })
    if (ins.error) return c.json({ error: ins.error.message }, 500)
  }
  return c.json({ ok: true, id: rawId, name: parsed.data.name, currency: parsed.data.currency })
})

portfolioRoutes.delete('/accounts/:id', async (c) => {
  const auth = c.get('auth')
  const rawId = c.req.param('id')
  if (!rawId || rawId === 'default') return c.json({ error: '默认账户不可删除' }, 400)
  const portfolioId = resolvePortfolioId(auth.userId, rawId)
  if (!portfolioId) return c.json({ error: '账户 ID 无效' }, 400)
  const supabase = createUserSupabase(c.env, auth.accessToken)
  if (!(await isActivePlanetMember(supabase, auth.userId))) return c.json({ error: 'Planet membership required' }, 403)
  const delPos = await supabase.from('portfolio_positions').delete().eq('portfolio_id', portfolioId)
  if (delPos.error) return c.json({ error: delPos.error.message }, 500)
  const delAcc = await supabase.from('portfolios').delete().eq('portfolio_id', portfolioId).select('portfolio_id')
  if (delAcc.error) return c.json({ error: delAcc.error.message }, 500)
  return c.json({ ok: true })
})

portfolioRoutes.get('/', async (c) => {
  const auth = c.get('auth')
  const account = c.req.query('account')
  const portfolioId = resolvePortfolioId(auth.userId, account)
  if (!portfolioId) return c.json({ error: '账户 ID 无效' }, 400)
  const supabase = createUserSupabase(c.env, auth.accessToken)
  if (!(await isActivePlanetMember(supabase, auth.userId))) return c.json({ error: 'Planet membership required' }, 403)
  const result = await loadPortfolio(supabase, auth.userId, account)
  return result.error ? c.json({ error: result.error }, 500) : c.json(result.portfolio)
})

portfolioRoutes.put('/', async (c) => {
  const auth = c.get('auth')
  const account = c.req.query('account')
  const portfolioId = resolvePortfolioId(auth.userId, account)
  if (!portfolioId) return c.json({ error: '账户 ID 无效' }, 400)
  const body = parsePortfolioInput(await c.req.json().catch(() => null))
  if ('error' in body) return c.json(body, 400)

  const supabase = createUserSupabase(c.env, auth.accessToken)
  if (!(await isActivePlanetMember(supabase, auth.userId))) return c.json({ error: 'Planet membership required' }, 403)
  const error = await savePortfolio(supabase, auth.userId, body.data, account)
  if (error) return c.json({ error }, 500)
  const isDefault = portfolioId === `USER_LIVE:${auth.userId}`
  const valuation = isDefault
    ? await refreshPortfolioTotalEquity(
        { supabase, fetch: globalThis.fetch, market: c.env.MARKET },
        auth.userId,
        {
          quoteEndpoint: `${(c.env.TICKFLOW_API_BASE || 'https://api.tickflow.org').replace(/\/$/, '')}/v1/quotes`,
          cnyRates: {
            HKD: positiveRate(c.env.PORTFOLIO_HKD_CNY_RATE),
            USD: positiveRate(c.env.PORTFOLIO_USD_CNY_RATE),
          },
        },
      )
    : { ok: true as const }
  const result = await loadPortfolio(supabase, auth.userId, account)
  if (result.error) return c.json({ error: result.error }, 500)
  return c.json({
    ...result.portfolio,
    ...(valuation.ok ? {} : { valuation_warning: valuation.message }),
  })
})

export function parsePortfolioInput(raw: unknown):
  | { data: z.infer<typeof PORTFOLIO_SCHEMA> }
  | { error: string; details?: unknown } {
  const parsed = PORTFOLIO_SCHEMA.safeParse(raw)
  if (!parsed.success) return { error: 'Invalid portfolio', details: parsed.error.flatten() }
  const positions = []
  for (const item of parsed.data.positions) {
    const code = normalizePortfolioCode(item.code)
    if (!code) {
      return {
        error: `Invalid position code: ${item.code}`,
        details: 'Use A-share 6 digits, HK like 00700.HK, or US like AAPL.US',
      }
    }
    if (!code.endsWith('.US') && !Number.isInteger(item.shares)) {
      return { error: 'Invalid portfolio', details: `非美股标的 ${code} 股数必须为整数` }
    }
    positions.push({ ...item, code })
  }
  const codes = positions.map((item) => item.code)
  if (new Set(codes).size !== codes.length) return { error: 'Duplicate position code' }
  return { data: { ...parsed.data, positions } }
}

async function loadPortfolio(supabase: ReturnType<typeof createUserSupabase>, userId: string, account?: string | null) {
  const portfolioId = resolvePortfolioId(userId, account) || `USER_LIVE:${userId}`
  const [portfolioResult, positionsResult] = await Promise.all([
    supabase.from('portfolios').select('currency, free_cash, total_equity, updated_at').eq('portfolio_id', portfolioId).maybeSingle(),
    supabase.from('portfolio_positions').select('code, name, shares, cost_price, buy_dt').eq('portfolio_id', portfolioId).order('buy_dt', { ascending: false }),
  ])
  const positions = z.array(POSITION_SCHEMA).safeParse(positionsResult.data || [])
  const rawCur = String(portfolioResult.data?.currency || 'CNY').toUpperCase()
  const currency = rawCur === 'USD' || rawCur === 'HKD' ? rawCur : 'CNY'
  const error = portfolioResult.error?.message || positionsResult.error?.message ||
    (positions.success ? '' : 'Stored portfolio data is invalid')
  return {
    error,
    portfolio: {
      currency,
      free_cash: Number(portfolioResult.data?.free_cash || 0),
      total_equity: portfolioResult.data?.total_equity == null ? null : Number(portfolioResult.data.total_equity),
      valuation_updated_at: portfolioResult.data?.updated_at || null,
      positions: positions.success ? positions.data : [],
    },
  }
}

function positiveRate(raw: string | undefined): number | undefined {
  const value = Number(raw || 0)
  return Number.isFinite(value) && value > 0 ? value : undefined
}

export async function savePortfolio(
  supabase: ReturnType<typeof createUserSupabase>,
  userId: string,
  portfolio: z.infer<typeof PORTFOLIO_SCHEMA>,
  account?: string | null,
): Promise<string> {
  const portfolioId = resolvePortfolioId(userId, account) || `USER_LIVE:${userId}`
  const { data: existing, error: readError } = await supabase
    .from('portfolio_positions')
    .select('code')
    .eq('portfolio_id', portfolioId)
  if (readError) return readError.message

  // Match by normalized code so legacy HK `700.HK` updates in place to `00700.HK`.
  // Exact-string matching would delete+insert and silently drop stop_loss (not in PUT body).
  const existingByNormalized = mapExistingCodesByNormalized(existing || [])
  const claimedDbCodes = new Set<string>()

  // Fail closed before any mutation: a missing buy_dt on add must not delete other lots first.
  for (const position of portfolio.positions) {
    if (existingByNormalized.has(position.code)) continue
    const buyDt = String(position.buy_dt || '').trim()
    if (!buyDt) return MISSING_BUY_DT_ERROR
    if (!isValidBuyDt(buyDt)) return 'buy_dt 必须是合法日期 YYYYMMDD 或 YYYY-MM-DD'
  }

  for (const position of portfolio.positions) {
    const dbCode = existingByNormalized.get(position.code)
    if (dbCode) {
      claimedDbCodes.add(dbCode)
      const error = await savePosition(supabase, portfolioId, position, 'update', dbCode)
      if (error) return error
      continue
    }
    const error = await savePosition(supabase, portfolioId, position, 'add')
    if (error) return error
  }
  const removed = (existing || [])
    .map((item) => String(item.code))
    .filter((code) => !claimedDbCodes.has(code))
  const deleteError = await deleteRemovedPositions(supabase, portfolioId, removed)
  if (deleteError) return deleteError
  return (await saveFreeCash(supabase, portfolioId, portfolio.free_cash)) || ''
}

/** First DB code wins when several legacy spellings normalize to the same symbol. */
export function mapExistingCodesByNormalized(
  rows: Array<{ code?: unknown }>,
): Map<string, string> {
  const map = new Map<string, string>()
  for (const row of rows) {
    const dbCode = String(row.code || '')
    if (!dbCode) continue
    const key = normalizePortfolioCode(dbCode) || dbCode.toUpperCase()
    if (!map.has(key)) map.set(key, dbCode)
  }
  return map
}

async function saveFreeCash(
  supabase: ReturnType<typeof createUserSupabase>,
  portfolioId: string,
  freeCash: number,
): Promise<string> {
  const updated = await supabase.from('portfolios').update({ free_cash: freeCash }).eq('portfolio_id', portfolioId).select('portfolio_id')
  if (updated.error) return updated.error.message
  if ((updated.data || []).length > 0) return ''
  const inserted = await supabase.from('portfolios').insert({ portfolio_id: portfolioId, free_cash: freeCash })
  return inserted.error?.message || ''
}

async function deleteRemovedPositions(
  supabase: ReturnType<typeof createUserSupabase>,
  portfolioId: string,
  codes: string[],
): Promise<string> {
  for (const code of codes) {
    // RLS 拒绝 DELETE 时常返回 [] 不报错；不看命中行会把「应删未删」当成全量保存成功。
    const result = await supabase
      .from('portfolio_positions')
      .delete()
      .eq('portfolio_id', portfolioId)
      .eq('code', code)
      .select('code')
    if (result.error) return result.error.message
    if (!Array.isArray(result.data) || result.data.length === 0) {
      return `删除持仓未命中: ${code}`
    }
  }
  return ''
}

export async function savePosition(
  supabase: ReturnType<typeof createUserSupabase>,
  portfolioId: string,
  position: z.infer<typeof POSITION_SCHEMA>,
  mode: 'add' | 'update',
  matchCode = position.code,
): Promise<string> {
  const record = positionWriteRecord(portfolioId, position)
  if (mode === 'update') {
    const updated = await supabase
      .from('portfolio_positions')
      .update(record)
      .eq('portfolio_id', portfolioId)
      .eq('code', matchCode)
      .select('code')
    if (updated.error) return updated.error.message
    if ((updated.data || []).length > 0) return ''
    return '持仓不存在，无法 update；请改用 add 并提供建仓日 buy_dt'
  }
  const buyDt = String(record.buy_dt || '').trim()
  if (!buyDt) return MISSING_BUY_DT_ERROR
  if (!isValidBuyDt(buyDt)) return 'buy_dt 必须是合法日期 YYYYMMDD 或 YYYY-MM-DD'
  const inserted = await supabase.from('portfolio_positions').insert(record)
  return inserted.error?.message || ''
}

export function positionWriteRecord(
  portfolioId: string,
  position: z.infer<typeof POSITION_SCHEMA>,
): Record<string, unknown> {
  const buyDt = (position.buy_dt || '').trim()
  const record: Record<string, unknown> = {
    code: position.code,
    name: position.name || position.code,
    shares: position.shares,
    cost_price: position.cost_price,
    portfolio_id: portfolioId,
  }
  if (buyDt) record.buy_dt = buyDt
  return record
}
