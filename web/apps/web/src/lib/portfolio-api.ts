import { z } from 'zod'
import { apiUrl } from './api-url'

function normalizeBuyDate(value: unknown): unknown {
  if (value === '' || value == null) return null
  if (typeof value !== 'string') return value
  const text = value.trim()
  return /^\d{8}$/.test(text) ? `${text.slice(0, 4)}-${text.slice(4, 6)}-${text.slice(6)}` : text
}

const positionSchema = z.object({
  code: z.union([z.string(), z.number()]),
  name: z.string().nullable(),
  shares: z.number(),
  cost_price: z.number(),
  buy_dt: z.preprocess(
    normalizeBuyDate,
    z.string().regex(/^\d{4}-\d{2}-\d{2}$/).nullable(),
  ),
})

const currencySchema = z.enum(['CNY', 'USD', 'HKD'])
export type PortfolioCurrency = z.infer<typeof currencySchema>

export function currencySymbol(currency?: string | null): string {
  const c = String(currency || 'CNY').toUpperCase()
  return c === 'USD' ? '$' : c === 'HKD' ? 'HK$' : '¥'
}

const portfolioSchema = z.object({
  currency: currencySchema.optional(),
  free_cash: z.number(),
  total_equity: z.number().nullable().optional(),
  valuation_updated_at: z.string().nullable().optional(),
  valuation_warning: z.string().optional(),
  positions: z.array(positionSchema),
})

const errorSchema = z.object({ error: z.string() })

const accountSchema = z.object({
  id: z.string(),
  name: z.string(),
  currency: currencySchema.default('CNY'),
  free_cash: z.number(),
  total_equity: z.number().nullable().optional(),
  updated_at: z.string().nullable().optional(),
  is_default: z.boolean(),
})

export type Position = z.infer<typeof positionSchema>
export type Portfolio = z.infer<typeof portfolioSchema>
export type PortfolioAccount = z.infer<typeof accountSchema>

export const EMPTY_PORTFOLIO: Portfolio = { free_cash: 0, total_equity: null, positions: [] }

/** Cloud PUT is a full replace. Never enable save until GET has returned real data. */
export function canPersistCloudPortfolio(loaded: Portfolio | undefined): boolean {
  return loaded != null
}

function accountQuery(accountId?: string): string {
  const id = String(accountId || '').trim()
  return id && id !== 'default' ? `?account=${encodeURIComponent(id)}` : ''
}

export async function listPortfolioAccounts(accessToken: string): Promise<PortfolioAccount[]> {
  const response = await fetch(apiUrl('/api/portfolio/accounts'), {
    headers: { Authorization: `Bearer ${accessToken}` },
  })
  const payload = await response.json().catch(() => null)
  if (!response.ok) {
    const message = errorSchema.safeParse(payload)
    throw new Error(message.success ? message.data.error : '读取账户列表失败')
  }
  const parsed = z.object({ accounts: z.array(accountSchema) }).safeParse(payload)
  if (!parsed.success) throw new Error('账户列表格式异常')
  return parsed.data.accounts
}

export async function createPortfolioAccount(accessToken: string, name: string, currency: PortfolioCurrency = 'CNY', freeCash = 0): Promise<PortfolioAccount> {
  const response = await fetch(apiUrl('/api/portfolio/accounts'), {
    method: 'POST',
    headers: { Authorization: `Bearer ${accessToken}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({ name, currency, free_cash: freeCash }),
  })
  const payload = await response.json().catch(() => null)
  if (!response.ok) {
    const message = errorSchema.safeParse(payload)
    throw new Error(message.success ? message.data.error : '创建账户失败')
  }
  const parsed = z.object({ account: accountSchema }).safeParse(payload)
  if (!parsed.success) throw new Error('创建账户响应异常')
  return parsed.data.account
}

export async function updatePortfolioAccount(accessToken: string, id: string, patch: { name?: string; currency?: PortfolioCurrency }): Promise<void> {
  const response = await fetch(apiUrl(`/api/portfolio/accounts/${encodeURIComponent(id)}`), {
    method: 'PATCH',
    headers: { Authorization: `Bearer ${accessToken}`, 'Content-Type': 'application/json' },
    body: JSON.stringify(patch),
  })
  if (!response.ok) {
    const payload = await response.json().catch(() => null)
    const message = errorSchema.safeParse(payload)
    throw new Error(message.success ? message.data.error : '更新账户失败')
  }
}

export async function deletePortfolioAccount(accessToken: string, id: string): Promise<void> {
  const response = await fetch(apiUrl(`/api/portfolio/accounts/${encodeURIComponent(id)}`), {
    method: 'DELETE',
    headers: { Authorization: `Bearer ${accessToken}` },
  })
  if (!response.ok) {
    const payload = await response.json().catch(() => null)
    const message = errorSchema.safeParse(payload)
    throw new Error(message.success ? message.data.error : '删除账户失败')
  }
}

export async function requestPortfolio(
  method: 'GET' | 'PUT',
  accessToken: string,
  portfolio?: Portfolio,
  fetcher: typeof fetch = fetch,
  accountId?: string,
): Promise<Portfolio> {
  const response = await fetcher(apiUrl(`/api/portfolio${accountQuery(accountId)}` as `/api/${string}`), {
    method,
    headers: {
      Authorization: `Bearer ${accessToken}`,
      ...(portfolio ? { 'Content-Type': 'application/json' } : {}),
    },
    ...(portfolio ? { body: JSON.stringify(portfolio) } : {}),
  })
  const payload = await response.json().catch(() => null)
  if (!response.ok) {
    const message = errorSchema.safeParse(payload)
    throw new Error(message.success ? message.data.error : '持仓服务请求失败')
  }
  const parsed = portfolioSchema.safeParse(payload)
  if (!parsed.success) throw new Error('持仓服务返回数据不完整，请稍后重试')
  return parsed.data
}
