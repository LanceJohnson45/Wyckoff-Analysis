import { createAnthropic } from '@ai-sdk/anthropic'
import { createOpenAI } from '@ai-sdk/openai'
import { generateText } from 'ai'
import { Hono } from 'hono'
import { z } from 'zod'
import {
  normalizeTickFlowSymbol,
  isGoogleGeminiChat,
  patchGeminiRequestBody,
  PROVIDER_BASE_URLS,
  PROVIDER_DEFAULT_MODELS,
  isAllowedModelBaseUrl,
  isPublicModelUrl,
  resolveOfficialDeepSeekModel,
  type Provider,
} from '@wyckoff/shared'
import { authMiddleware, type AuthContext } from '../middleware/auth'
import type { Env } from '../app'
import { anthropicBaseUrl, modelSessionFetch, patchDeepSeekApiBody } from '../services/chat-language-model'

type SettingsBindings = { Bindings: Env; Variables: { auth: AuthContext } }
type ModelTestConfig = z.infer<typeof MODEL_TEST_SCHEMA>

export const settingsRoutes = new Hono<SettingsBindings>()

settingsRoutes.use('*', authMiddleware)

settingsRoutes.get('/', async (c) => {
  return c.json({ message: 'Settings endpoint - Phase 2' })
})

settingsRoutes.put('/', async (c) => {
  return c.json({ message: 'Settings save endpoint - Phase 2' })
})

settingsRoutes.post('/test-model', async (c) => {
  const body = await c.req.json().catch(() => null)
  const parsed = MODEL_TEST_SCHEMA.safeParse(body)
  if (!parsed.success) return c.json({ ok: false, error: '模型配置不完整' }, 400)

  const config = normalizeModelConfig(parsed.data)
  const allowed = c.env.MODEL_FETCH ? isPublicModelUrl : isAllowedModelBaseUrl
  if (!allowed(config.base_url)) return c.json({ ok: false, error: '模型 API 地址无效或不可用' }, 400)

  try {
    const result = await generateText({
      model: providerModel(config, c.env.MODEL_FETCH && modelSessionFetch(c.env.MODEL_FETCH)),
      maxRetries: 0,
      prompt: '请仅回复 OK。这是一条 Wyckoff 设置页模型连通性测试请求。',
      temperature: 0,
      // Thinking tokens share the output budget with the visible probe answer.
      maxOutputTokens: isGoogleGeminiChat(`${config.base_url.replace(/\/+$/, '')}/chat/completions`) ? 1024 : 8,
      abortSignal: c.req.raw.signal,
    })
    if (!result.text.trim()) {
      return c.json({ ok: false, error: '模型响应没有正文，连通性测试未通过，请检查模型和输出额度。' }, 422)
    }
    return c.json({
      ok: true,
      provider: config.provider,
      model: config.model,
      message: '模型连通性正常',
      sample: result.text.slice(0, 40),
    })
  } catch (error) {
    // The private site's gateway replaces 502 JSON with an HTML error page.
    return c.json({ ok: false, error: modelTestError(error) }, c.env.MODEL_FETCH ? 422 : 502)
  }
})

function modelTestError(error: unknown): string {
  const status = error && typeof error === 'object' && 'statusCode' in error ? error.statusCode : undefined
  if (typeof status !== 'number') return '未取得有效的模型响应，请检查公网 HTTPS 地址、接口协议和网络连接。'
  const hints: Record<number, string> = {
    400: '请检查接口协议和模型 ID。',
    401: '密钥验证失败，请检查 API Key 和所属工作区。',
    402: '请检查账户余额及所选计费入口。',
    403: '请检查模型权限、套餐范围和使用限制。',
    404: '请检查 Base URL 和模型 ID。',
    429: '请求被限流或额度已用尽，请检查用量后再试。',
  }
  const hint = hints[status] ?? (status >= 500 ? '模型服务暂时不可用，请稍后重试。' : '请检查模型配置。')
  return `模型服务返回 HTTP ${status}，${hint}`
}

settingsRoutes.post('/test-data-source', async (c) => {
  if (c.env.MARKET) {
    const bars = await c.env.MARKET(['SPY.US'], 1, true)
    const asOf = bars['SPY.US']?.[0]?.date
    if (!asOf) return c.json({ ok: false, error: '行情库缺少 SPY 基准日线' }, 503)
    return c.json({ ok: true, source: 'postgresql', asOf, message: `行情库可用，SPY 截至 ${asOf}` })
  }
  const body = await c.req.json().catch(() => null)
  const parsed = DATA_SOURCE_TEST_SCHEMA.safeParse(body)
  if (!parsed.success) return c.json({ ok: false, error: 'TickFlow API Key 不能为空' }, 400)

  try {
    const symbol = normalizeTickFlowSymbol('000001')
    const params = new URLSearchParams({ symbol, period: '1d', count: '1', adjust: 'forward' })
    const response = await fetch(`https://api.tickflow.org/v1/klines?${params}`, {
      headers: { 'x-api-key': parsed.data.tickflow_api_key },
      signal: c.req.raw.signal,
    })
    const payload = await response.json().catch(() => null)
    if (!response.ok) {
      return c.json({ ok: false, error: tickFlowError(response.status, payload) }, 502)
    }
    const rows = tickFlowRowCount(payload)
    if (rows <= 0) return c.json({ ok: false, error: 'TickFlow 返回为空，请检查 Key 权限或稍后重试。' }, 502)
    return c.json({ ok: true, source: 'tickflow', symbol, rows, message: 'TickFlow 连通性正常' })
  } catch (error) {
    return c.json({ ok: false, error: normalizeConnectivityError(error) }, 502)
  }
})

const MODEL_TEST_SCHEMA = z.object({
  provider: z.enum(['1route', 'gemini', 'openai', 'deepseek', 'anthropic']),
  api_key: z.string().trim().min(1),
  model: z.string().trim().min(1),
  base_url: z.string().trim().optional().default(''),
})

const DATA_SOURCE_TEST_SCHEMA = z.object({
  tickflow_api_key: z.string().trim().min(1),
})

function normalizeModelConfig(config: ModelTestConfig): Required<ModelTestConfig> {
  const provider = config.provider
  return {
    provider,
    api_key: config.api_key,
    model: config.model || PROVIDER_DEFAULT_MODELS[provider],
    base_url: config.base_url || providerDefaultBaseUrl(provider),
  }
}

function providerDefaultBaseUrl(provider: Provider): string {
  if (provider === 'gemini') return 'https://generativelanguage.googleapis.com/v1beta/openai'
  if (provider === 'anthropic') return 'https://api.anthropic.com'
  return PROVIDER_BASE_URLS[provider]
}

function providerModel(config: Required<ModelTestConfig>, send = globalThis.fetch) {
  if (config.provider === 'anthropic') {
    const baseURL = anthropicBaseUrl(config.base_url)
    return createAnthropic({ apiKey: config.api_key, baseURL, fetch: send }).chat(config.model)
  }
  const resolved = resolveOfficialDeepSeekModel(config.provider, config.model, config.base_url)
  const fetchImpl: typeof globalThis.fetch = async (input, init) => {
    const requestUrl = typeof input === 'string' ? input : input instanceof URL ? input.href : input.url
    const body = config.provider === 'deepseek' ? patchDeepSeekApiBody(requestUrl, init?.body, 'off') : init?.body
    return send(input, { ...init, body: patchGeminiRequestBody(requestUrl, body, 'probe'), redirect: 'error' })
  }
  return createOpenAI({ apiKey: config.api_key, baseURL: config.base_url, fetch: fetchImpl }).chat(resolved.model)
}

function tickFlowRowCount(payload: unknown): number {
  if (!payload || typeof payload !== 'object') return 0
  const obj = payload as Record<string, unknown>
  if (Array.isArray(obj.data)) return obj.data.length
  if (Array.isArray(obj.records)) return obj.records.length
  return tickFlowTableRowCount(obj.data) || tickFlowTableRowCount(obj)
}

function tickFlowTableRowCount(raw: unknown): number {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return 0
  const table = raw as Record<string, unknown>
  if (Array.isArray(table.timestamp)) return table.timestamp.length
  for (const value of Object.values(table)) {
    const rows = tickFlowTableRowCount(value)
    if (rows > 0) return rows
  }
  return 0
}

function tickFlowError(status: number, payload: unknown): string {
  const message = payload && typeof payload === 'object'
    ? String((payload as { message?: unknown; error?: unknown }).message || (payload as { error?: unknown }).error || '')
    : ''
  return `TickFlow 连通性失败（HTTP ${status}${message ? `: ${message}` : ''}）`
}

function normalizeConnectivityError(error: unknown): string {
  if (error instanceof Error && error.message) return error.message
  return String(error || '连通性测试失败')
}
