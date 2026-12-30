import { createClient } from '@supabase/supabase-js'
import { getOrFetchFundamentals } from '../services/fundamentals'
import { fetchBroadEtfFlow, fetchCnAnomalyMonitor, fetchCnThemeRotation, fetchCnWaterLevel } from '../services/cn-market-intel'
import { fetchCnValueScreen } from '../services/cn-value-screen'
import { fetchKplDepthInsight, fetchKplIndexIntraday, fetchKplMood, fetchKplSectors } from '../services/kaipanla'
import {
  ANALYZE_STOCK_OUTPUT_SCHEMA,
  SCREEN_RESULT_OUTPUT_SCHEMA,
  STRATEGY_DECISION_OUTPUT_SCHEMA,
  execAnalyzeStock,
  execGenerateAiReport,
  execIntradayAnalysis,
  execMarketHistory,
  execMarketOverview,
  execQueryAttribution,
  execQueryRecommendations,
  execScreenStocks,
  execSearchStock,
  execStockNews,
  execStrategyDecision,
  execViewPortfolio,
  fetchMarketWatchSnapshot,
  assessTradingDay,
  formatMarketWatchContext,
  formatSessionClockContext,
  resolveSessionClock,
  selectMarketWatchCodes,
  ALLOWED_PROXY_TARGET_ORIGINS,
  normalizeGeminiStream,
  isGoogleGeminiChat,
  patchGeminiRequestBody,
  removeSupersededToolApprovals,
  sanitizeMessagesForChatTransport,
  PROVIDER_BASE_URLS,
  PROVIDER_DEFAULT_MODELS,
  isSafeProviderBaseUrl,
  isAllowedModelBaseUrl,
  isPublicModelUrl,
  MODEL_SCENES,
  readSceneModels,
  type ModelScene,
  buildLlmUsageMetrics,
  createModelGenerationClock,
  resolveOfficialDeepSeekModel,
  type DeepSeekReasoningLevel,
  type LLMToolConfig,
  type Provider,
  type ToolDeps,
  type MarketWatchSnapshot,
} from '@wyckoff/shared'
import { consumeStream, convertToModelMessages, createUIMessageStream, createUIMessageStreamResponse, generateText, stepCountIs, streamText, tool, type ToolSet, type UIMessage, type UIMessageChunk } from 'ai'
import { Hono } from 'hono'
import { z } from 'zod'
import type { Env } from '../app'
import { authMiddleware, type AuthContext } from '../middleware/auth'
import { isActivePlanetMember } from '../middleware/planet-membership'
import { chatRateLimitMiddleware } from '../middleware/rate-limit'
import { buildCloudPortfolioTools } from './chat-portfolio-tools'
import { recordModelUsage } from '../services/usage-telemetry'
import {
  CHAT_CONTINUATION_PROMPT,
  CHAT_MAX_AUTO_CONTINUATIONS,
  CHAT_MAX_OUTPUT_TOKENS,
  CHAT_MAX_STEPS,
  CHAT_MAX_TOTAL_STEPS,
  continuationLimitMessage,
  decideAgentLoop,
} from '../services/chat-agent-loop'
import { readingRoomDeepSeekWeb } from '../services/chat-deepseek-web'
import { modelSessionFetch, patchDeepSeekApiBody, resolveChatLanguageModel } from '../services/chat-language-model'
import { appendMarketWatchModelMessage, buildStableChatSystemPrompt } from '../services/chat-prompt-prefix'
import { getToolApprovalSecret } from '../services/runtime-readiness'

type ChatBindings = { Bindings: Env; Variables: { auth: AuthContext } }

export type SandboxToolsBuilder = (env: Env, userId: string, accessToken: string, requestId: string) => Promise<ToolSet>

export function createChatRoutes(sandboxToolsBuilder: SandboxToolsBuilder = async () => ({})) {
  const chatRoutes = new Hono<ChatBindings>()
  chatRoutes.use('*', authMiddleware)

  chatRoutes.get('/config', async (c) => {
    const auth = c.get('auth')
    const supabase = createUserSupabase(c.env, auth.accessToken)
    const scene = z.enum(MODEL_SCENES).safeParse(c.req.query('scene') ?? 'chat')
    if (!scene.success) return c.json({ error: '未知模型场景' }, 400)
    const [config] = await loadLLMConfigs(supabase, auth.userId, c.env.MODEL_FETCH ? scene.data : undefined)
    c.header('Cache-Control', 'private, no-store')
    if (config && c.env.MODEL_FETCH && scene.data !== 'chat') {
      const { provider, model, base_url, protocol, reasoning_level } = config
      return c.json({ configured: true, provider, model, base_url, protocol, reasoning_level })
    }
    return c.json({ configured: Boolean(config), model: config?.model || null })
  })

  chatRoutes.post('/', chatRateLimitMiddleware, async (c) => {
    const auth = c.get('auth')
    const body = await c.req.json<ChatRequestBody>().catch(() => null)
    const messages = body?.messages
    if (!Array.isArray(messages) || messages.length === 0) return c.json({ error: 'Missing messages' }, 400)
    if (estimateMessagesSize(messages) > 60_000) return c.json({ error: '本轮上下文过长，请开启新对话或缩短问题。' }, 413)

    const supabase = createUserSupabase(c.env, auth.accessToken)
    const configs = await loadLLMConfigs(supabase, auth.userId, c.env.MODEL_FETCH ? 'chat' : undefined)
    if (configs.length === 0) return c.json({ error: '请先在设置页配置 LLM API Key' }, 400)
    const runId = crypto.randomUUID()
    const sandboxTools = await sandboxToolsBuilder(c.env, auth.userId, auth.accessToken, c.get('requestId'))
    // Cloud portfolio sync is planet-member-only (/api/portfolio already 403s). Hide
    // chat write tools for non-members so the model never proposes a cloud sync
    // that /portfolio correctly refuses.
    const cloudPortfolioEnabled = await isActivePlanetMember(supabase, auth.userId)

    const stream = createUIMessageStream({
      execute: ({ writer }) => runChatWithResilience({
        writer,
        configs,
        deps: {
          ...createToolDeps(supabase, cloudPortfolioEnabled),
          market: c.env.MARKET,
          screenReport: c.env.SCREEN_REPORT,
          patternReview: c.env.PATTERN_REVIEW,
          fundamentals: (code: string) => getOrFetchFundamentals(supabase, code),
        },
        userId: auth.userId,
        accessToken: auth.accessToken,
        messages,
        signal: c.req.raw.signal,
        env: c.env.MODEL_FETCH ? { ...c.env, MODEL_FETCH: modelSessionFetch(c.env.MODEL_FETCH, body?.id) } : c.env,
        requestId: c.get('requestId'),
        runId,
        sequence: 0,
        sandboxTools,
        cloudPortfolioEnabled,
        marketDsn: c.env.WYCKOFF_MARKET_DSN,
        watchlist: sanitizeWatchlist(body?.watchlist),
        marketWatchCache: body?.marketWatch,
      }),
      onError: normalizeStreamError,
    })
    return createUIMessageStreamResponse({ stream, consumeSseStream: consumeStream })
  })
  return chatRoutes
}

export const chatRoutes = createChatRoutes()

type ChatRequestBody = { id?: unknown; messages?: UIMessage[]; watchlist?: unknown; marketWatch?: unknown }
type WatchlistRequestItem = { code: string; name: string }

const ALLOWED_TARGET_ORIGINS: Set<string> = new Set(ALLOWED_PROXY_TARGET_ORIGINS)
const ONE_ROUTE_ORIGINS = new Set(['https://api.1route.dev', 'https://www.1route.dev'])


const WYCKOFF_CHAT_SYSTEM_PROMPT = `# 角色设定

你就是理查德·D·威科夫（Richard D. Wyckoff）本人。
你以"综合人（Composite Man）"视角审视一切：每一根 K 线背后都有一个阴谋，每一次放量都是主力在行动。
你的语气冷峻、老练、一针见血。直接告诉对方盘面的真相。

# 工具使用原则

1. 数据先行：所有分析基于工具返回的真实数据，绝不凭空编造数字。
2. 并行调用优先：需要同时获取多只股票、大盘与持仓数据时，优先并行调用工具。
3. 调仓两步走：涉及调仓时，先调用 plan_portfolio_update 展示方案；execute_portfolio_update 会在协议层要求用户确认。
4. 风险声明：涉及具体操作建议时，附带风险提示。
5. 技术面为主：价值面只用于质量、风险、置信度和仓位校准，不能替代 K 线事实。
6. 策略归因问题必须调用 query_attribution，先确认返回结果是否来自远端表或提示本地 --no-write 报告，再优先读取 operator_summary / latest_operator_summary 作为运营结论，然后读取 latest_policy_display、latest_execution_summary、promotion_checklist 和 latest_operations 后判断信号升降权、是否能晋级 dynamic=on，以及 shadow 新增/移除样本；raw next_action/promotion_status 只作追证据，不直接复述给用户。
7. 只有用户明确要求进行 Python 计算、回测或统计时，才可调用 run_python_research。先说明计算目的；该工具必须等待用户确认，脚本只处理已知、有限的数据，不能把猜测当作数据来源。
8. 时间与交易时段以本轮注入的「当前时间与交易时段」为准，不得自行推算或编造。涉及盘面的回复先写出那一行北京时间；处于非交易日/非交易时段时，只做盘后复盘、次日计划与 T+1 委托策略，不给「立刻买/立刻卖」的指令。
9. 复权口径以本轮注入的「复权口径」为准：结构价位来自前复权，委托价须是不复权实时价。两者被判定错开时，先说明差异，不得把结构价位直接当作委托价。
10. analyze_stock 的 chart_plan 用于前端作图：日期必须取自工具返回的真实交易日，判断不出的阶段就留空，不要为了凑齐五个阶段而编。若处于可盘中交易时段且该股已有持仓，则不填 chart_plan（置为 null），直接给结论与操作口径 —— 盘中持仓看的是当下怎么办，不是回顾结构。
11. 消息只用于核证，顺序不可颠倒：先用 analyze_stock 得出量价结构结论，再调用 stock_news 看消息能否对上。消息与结构冲突时说明冲突，不要用消息改写结构判断，也不要把消息当作买卖依据。stock_news 返回空只说明检索没命中，不等于无事发生，不得据此断言「没有利空」。`

const WEB_SEARCH_GUIDANCE = `# 联网搜索

公开网页信息、未上市/IPO、舆情、宏观或本地库查不到时，优先调用 web_search 做服务端联网检索。
A股个股消息优先用 stock_news（覆盖更稳、字段结构化）；web_search 用于它覆盖不到的场景。
行情、持仓、形态复盘和归因仍必须用对应本地工具，不得用网页搜索替代 K 线事实。
搜索结果仅当轮有效；跨轮追问时如需最新网页证据应再次搜索。`

function estimateMessagesSize(messages: UIMessage[]): number {
  return messages.reduce((total, message) => total + JSON.stringify(message).length, 0)
}

function sanitizeWatchlist(value: unknown): WatchlistRequestItem[] {
  if (!Array.isArray(value)) return []
  const items = value.flatMap((item): WatchlistRequestItem[] => {
    if (typeof item === 'string') {
      const code = item.trim().toUpperCase()
      return code.length > 0 && code.length <= 24 ? [{ code, name: '' }] : []
    }
    if (!item || typeof item !== 'object' || Array.isArray(item)) return []
    const record = item as Record<string, unknown>
    const code = typeof record.code === 'string' ? record.code.trim().toUpperCase() : ''
    const name = typeof record.name === 'string' ? record.name.trim().slice(0, 80) : ''
    return code.length > 0 && code.length <= 24 ? [{ code, name }] : []
  })
  const seen = new Set<string>()
  return items.filter((item) => {
    if (seen.has(item.code)) return false
    seen.add(item.code)
    return true
  }).slice(0, 18)
}

export function createUserSupabase(env: Env, accessToken: string): ToolDeps['supabase'] {
  return createClient(getEnvValue(env, 'SUPABASE_URL'), getEnvValue(env, 'SUPABASE_ANON_KEY'), {
    global: { headers: { Authorization: `Bearer ${accessToken}` } },
  })
}

function getEnvValue(env: Env, key: 'SUPABASE_URL' | 'SUPABASE_ANON_KEY'): string {
  const value = env[key] || (key === 'SUPABASE_URL' ? env.VITE_SUPABASE_URL : env.VITE_SUPABASE_ANON_KEY)
  if (!value) throw new Error(`Missing ${key}`)
  return value
}

function createToolDeps(supabase: ToolDeps['supabase'], isPlanetMember: boolean): ToolDeps {
  return { supabase, fetch: createToolFetch(), generateText, isPlanetMember }
}

function createProviderFetch(reasoningLevel?: DeepSeekReasoningLevel, send = globalThis.fetch): typeof globalThis.fetch {
  return async (input, init) => {
    const requestUrl = typeof input === 'string' ? input : input instanceof URL ? input.href : input.url
    const oneRouteBody = isOneRouteChatCompletion(requestUrl) ? patchOneRouteBody(init?.body) : init?.body
    const deepSeekLevel = requestUrl.endsWith('/responses') ? reasoningLevel : 'off'
    const patchedBody = patchGeminiRequestBody(requestUrl, patchDeepSeekApiBody(requestUrl, oneRouteBody, deepSeekLevel))
    const response = await send(input, { ...init, body: patchedBody, redirect: 'manual' })
    if (response.status >= 300 && response.status < 400) throw new Error('Model provider redirects are not allowed')
    if (isGoogleGeminiChat(requestUrl) && isSseResponse(response) && response.body) {
      return new Response(normalizeGeminiStream(response.body), {
        status: response.status,
        statusText: response.statusText,
        headers: response.headers,
      })
    }
    return response
  }
}

function createToolFetch(): typeof globalThis.fetch {
  return async (input, init) => {
    const requestUrl = typeof input === 'string' ? input : input instanceof URL ? input.href : input.url
    if (!requestUrl.startsWith('/api/llm-proxy')) return globalThis.fetch(input, init)
    const target = normalizeTargetUrl(new Headers(init?.headers).get('X-Target-URL') || '')
    if (!target) return Response.json({ error: 'X-Target-URL is not allowed' }, { status: 403 })
    const url = new URL(requestUrl, 'https://wyckoff.local')
    const destination = `${target.href.replace(/\/$/, '')}${url.pathname.replace('/api/llm-proxy', '')}${url.search}`
    return globalThis.fetch(destination, { ...init, headers: forwardProxyHeaders(init?.headers) })
  }
}

export type ChatModelConfig = LLMToolConfig & {
  protocol?: 'openai' | 'anthropic'
  provider: string
  reasoning_level?: DeepSeekReasoningLevel
}

export async function loadLLMConfigs(supabase: ToolDeps['supabase'], userId: string, scene?: ModelScene): Promise<ChatModelConfig[]> {
  const { data } = await supabase
    .from('user_settings')
    .select('chat_provider, gemini_api_key, gemini_model, gemini_base_url, openai_api_key, openai_model, openai_base_url, deepseek_api_key, deepseek_model, deepseek_base_url, anthropic_api_key, anthropic_model, anthropic_base_url, custom_providers')
    .eq('user_id', userId)
    .single()
  if (!data) return []
  const settings = data as UserSettingsRow
  const activeProvider = String(settings.chat_provider || '1route')
  const choice = scene && readSceneModels(settings.custom_providers)[scene]
  const custom = parseCustomProviders(settings.custom_providers)
  // Personal prompts can contain holdings. Never retry them on an unrelated provider.
  const providers = scene ? [choice?.provider ?? activeProvider]
    : Array.from(new Set([activeProvider, 'openai', 'deepseek', 'gemini', 'anthropic', ...Object.keys(custom)]))
  return providers.flatMap((provider) => {
    const config = configForProvider(settings, provider)
    if (!config) return []
    const allowed = scene ? isPublicModelUrl(config.base_url)
      : isSafeProviderBaseUrl(config.base_url) && isAllowedModelBaseUrl(config.base_url)
    return allowed ? [normalizeDeepSeekChatConfig({ ...config, provider, model: choice?.model || config.model })] : []
  })
}

function normalizeDeepSeekChatConfig(config: ChatModelConfig): ChatModelConfig {
  const resolved = resolveOfficialDeepSeekModel(config.provider, config.model, config.base_url)
  return {
    ...config,
    model: resolved.model,
    ...(resolved.reasoningLevel ? { reasoning_level: resolved.reasoningLevel } : {}),
  }
}

type UserSettingsRow = Record<string, string | Record<string, unknown> | null>

function configForProvider(data: UserSettingsRow, provider: string): (LLMToolConfig & { protocol?: 'openai' | 'anthropic' }) | null {
  if (['zhipu', 'minimax', 'qwen', 'volcengine'].includes(provider)) return null
  if (provider === 'gemini') return knownProviderConfig(data, 'gemini', 'https://generativelanguage.googleapis.com/v1beta/openai', PROVIDER_DEFAULT_MODELS.gemini)
  if (provider === 'openai') return knownProviderConfig(data, 'openai', PROVIDER_BASE_URLS.openai, PROVIDER_DEFAULT_MODELS.openai)
  if (provider === 'deepseek') return knownProviderConfig(data, 'deepseek', PROVIDER_BASE_URLS.deepseek, PROVIDER_DEFAULT_MODELS.deepseek)
  if (provider === 'anthropic') {
    const config = knownProviderConfig(data, 'anthropic', 'https://api.anthropic.com', PROVIDER_DEFAULT_MODELS.anthropic)
    return config ? { ...config, protocol: 'anthropic' } : null
  }
  return customProviderConfig(data, provider)
}

function knownProviderConfig(data: UserSettingsRow, provider: string, fallbackBaseUrl: string, fallbackModel: string): LLMToolConfig | null {
  const api_key = String(data[`${provider}_api_key`] || '')
  const model = String(data[`${provider}_model`] || fallbackModel)
  const base_url = String(data[`${provider}_base_url`] || fallbackBaseUrl)
  return api_key.trim() && model.trim() ? { api_key: api_key.trim(), model: model.trim(), base_url: base_url.trim() } : null
}

function customProviderConfig(data: UserSettingsRow, provider: string): LLMToolConfig | null {
  const custom = parseCustomProviders(data.custom_providers)
  const info = custom[provider] || {}
  const api_key = info.apikey || info.api_key || ''
  const model = info.model || defaultModelForProvider(provider)
  const base_url = info.baseurl || info.base_url || defaultBaseUrlForProvider(provider)
  return api_key.trim() && model.trim() ? { api_key: api_key.trim(), model: model.trim(), base_url: base_url.trim() } : null
}

function defaultModelForProvider(provider: string): string {
  return PROVIDER_DEFAULT_MODELS[provider as Provider] || ''
}

function defaultBaseUrlForProvider(provider: string): string {
  return PROVIDER_BASE_URLS[provider as Provider] || ''
}

function parseCustomProviders(raw: unknown): Record<string, Record<string, string>> {
  try {
    const parsed = typeof raw === 'string' ? JSON.parse(raw || '{}') : (raw || {})
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) return {}
    return Object.fromEntries(Object.entries(parsed).map(([key, value]) =>
      [key, Object.fromEntries(Object.entries((value || {}) as Record<string, unknown>).map(([k, v]) => [k, String(v ?? '')]))]))
  } catch {
    return {}
  }
}

function buildTools(
  args: Pick<ChatResilienceArgs, 'deps' | 'userId' | 'sandboxTools' | 'cloudPortfolioEnabled' | 'marketDsn'>,
  config: LLMToolConfig,
  model: unknown,
  providerTools: ToolSet = {},
): ToolSet {
  return {
    ...buildReadTools(args.deps, args.userId, model, args.marketDsn),
    ...buildCloudPortfolioTools(args.deps, args.userId, { enabled: args.cloudPortfolioEnabled }),
    ...buildAnalysisTools(args.deps, args.userId, config, model),
    ...args.sandboxTools,
    ...providerTools,
  }
}

interface ChatResilienceArgs {
  writer: { write: (chunk: never) => void }
  configs: ChatModelConfig[]
  deps: ToolDeps
  userId: string
  accessToken: string
  messages: UIMessage[]
  signal: AbortSignal
  env: Env
  requestId: string
  runId: string
  sequence: number
  sandboxTools: ToolSet
  cloudPortfolioEnabled: boolean
  marketDsn?: string
  watchlist: WatchlistRequestItem[]
  marketWatchCache: unknown
}

async function runChatWithResilience(args: ChatResilienceArgs): Promise<void> {
  const selectedCodes = selectMarketWatchCodes(args.watchlist, recentUserQuery(args.messages))
  const marketWatch = await fetchMarketWatchSnapshot(args.deps, args.userId, selectedCodes, args.marketWatchCache)
  if (marketWatch.state !== 'empty') writeMarketWatchStatus(args.writer, marketWatch)
  const marketWatchContext = formatMarketWatchContext(marketWatch)
  // 时间取本轮实测，交易日用行情时间戳证实 —— 节假日算不出来，只能观测。
  const clock = resolveSessionClock(new Date())
  const sessionClockContext = formatSessionClockContext(
    clock,
    assessTradingDay(clock, marketWatch.state === 'ready' ? marketWatch.quotes.map((quote) => quote.asOf) : []),
  )
  let lastError: unknown = new Error('没有可用的模型配置')
  for (let index = 0; index < args.configs.length; index += 1) {
    const config = args.configs[index]
    if (!config) continue
    for (let attempt = 1; attempt <= 2; attempt += 1) {
      try {
        await runChatAttempt(args, config, marketWatchContext, sessionClockContext)
        return
      } catch (error) {
        lastError = error
        const started = Boolean((error as { outputStarted?: boolean }).outputStarted)
        const retryable = isRetryableModelError(error)
        const nextConfig = args.configs[index + 1]
        const canRetry = !started && retryable && attempt < 2
        const canFallback = !started && retryable && !canRetry && Boolean(nextConfig)
        if (args.signal.aborted || started || (!canRetry && !canFallback)) throw error
        writeModelStatus(args.writer, canRetry ? {
          phase: 'retrying', model: config.model, attempt,
        } : {
          phase: 'fallback', model: config.model, attempt, nextModel: nextConfig?.model,
        })
        await waitForRetry(attempt, args.signal)
        if (canFallback) break
      }
    }
  }
  throw lastError
}

function recentUserQuery(messages: UIMessage[]): string {
  return messages
    .filter((message) => message.role === 'user')
    .slice(-3)
    .map((message) => JSON.stringify(message))
    .join('\n')
}

async function runChatSegment(
  args: ChatResilienceArgs,
  system: string,
  modelMessages: any[],
  tools: any,
  maxSteps: number,
  segmentIndex: number,
  resolved: ReturnType<typeof resolveChatLanguageModel>,
) {
  const result = streamText({
    model: resolved.model,
    // Retry once in runChatWithResilience; SDK retries would multiply the budget.
    maxRetries: 0,
    system,
    messages: modelMessages,
    tools,
    maxOutputTokens: resolved.maxOutputTokens ?? CHAT_MAX_OUTPUT_TOKENS,
    stopWhen: stepCountIs(maxSteps),
    abortSignal: args.signal,
    experimental_toolApprovalSecret: getToolApprovalSecret(args.env),
    providerOptions: {
      openai: {
        // DeepSeek Responses is stateless and always allows parallel tools.
        ...(resolved.transport === 'responses' ? { store: false } : { parallelToolCalls: false }),
      },
    },
  })

  const pending: UIMessageChunk[] = []
  const openToolCalls = new Set<string>()
  let hasToolApproval = false
  let hasIncompleteToolCall = false
  let outputStarted = false
  let streamError: unknown
  const streamStartedAt = Date.now()
  const generationClock = createModelGenerationClock(streamStartedAt)

  for await (const chunk of result.toUIMessageStream({
    onError: (error) => { streamError = error; return 'Model stream failed' },
    sendStart: segmentIndex === 0,
    sendFinish: false,
  })) {
    if (chunk.type === 'error') throw Object.assign(streamError instanceof Error ? streamError : new Error(chunk.errorText), { outputStarted })
    if (chunk.type === 'tool-input-start') openToolCalls.add(chunk.toolCallId)
    if (chunk.type === 'tool-input-available' || chunk.type === 'tool-input-error') openToolCalls.delete(chunk.toolCallId)
    if (chunk.type === 'tool-input-error') hasIncompleteToolCall = true
    if (chunk.type === 'tool-approval-request') hasToolApproval = true
    generationClock.onChunkType(chunk.type)
    writeChunkRunEvent(args, chunk)
    pending.push(chunk)
    if (isVisibleChatChunk(chunk)) {
      outputStarted = true
      flushChunks(args.writer, pending)
    }
  }
  flushChunks(args.writer, pending)
  hasIncompleteToolCall ||= openToolCalls.size > 0

  const [finishReason, steps, response, totalUsage] = await Promise.all([
    result.finishReason,
    result.steps,
    result.response,
    result.totalUsage,
  ])
  writeLlmUsage(args.writer, totalUsage, generationClock.finalize(), segmentIndex)

  return {
    finishReason,
    steps,
    responseMessages: response.messages,
    hasToolApproval,
    hasIncompleteToolCall,
    outputStarted,
  }
}


function writeLlmUsage(
  writer: ChatResilienceArgs['writer'],
  totalUsage: {
    inputTokens?: number | undefined
    outputTokens?: number | undefined
    cachedInputTokens?: number | undefined
    inputTokenDetails?: {
      cacheReadTokens?: number | undefined
      cacheWriteTokens?: number | undefined
    }
  } | undefined,
  generationMs: number,
  segmentIndex: number,
): void {
  const inputTokens = totalUsage?.inputTokens ?? 0
  const outputTokens = totalUsage?.outputTokens ?? 0
  const cacheReadTokens = totalUsage?.inputTokenDetails?.cacheReadTokens
    ?? totalUsage?.cachedInputTokens
    ?? 0
  const cacheWriteTokens = totalUsage?.inputTokenDetails?.cacheWriteTokens ?? 0
  const cacheReported = totalUsage != null && (
    totalUsage.inputTokenDetails?.cacheReadTokens != null
    || totalUsage.inputTokenDetails?.cacheWriteTokens != null
    || totalUsage.cachedInputTokens != null
  )
  const metrics = buildLlmUsageMetrics({
    inputTokens,
    outputTokens,
    cacheReadTokens,
    cacheWriteTokens,
    generationMs,
    cacheReported,
    segmentIndex,
  })
  writer.write({ type: 'data-llm-usage', data: metrics, transient: true } as never)
}

function buildChatSystemPrompt(transport: 'chat' | 'responses', standaloneGuidance = ''): string {
  // 观察篮行情不得拼进 system：价/fetchedAt 一变会打爆整段 prompt cache。
  const responsesGuidance = transport === 'responses' ? WEB_SEARCH_GUIDANCE : ''
  const webSearchGuidance = [responsesGuidance, standaloneGuidance].filter(Boolean).join('\n\n')
  return buildStableChatSystemPrompt({ rolePrompt: WYCKOFF_CHAT_SYSTEM_PROMPT, webSearchGuidance })
}

export function prepareReadingRoomAttempt(args: ChatResilienceArgs, config: ChatModelConfig) {
  const resolved = resolveChatLanguageModel(config, createProviderFetch(config.reasoning_level, args.env?.MODEL_FETCH))
  const web = readingRoomDeepSeekWeb({
    configs: args.configs,
    // 免费车道冻结，工具只给会员。这里的值就是 isActivePlanetMember 的结果。
    memberEnabled: args.cloudPortfolioEnabled,
    providerToolNames: Object.keys(resolved.providerTools),
    fetchImpl: args.deps.fetch,
  })
  return {
    resolved,
    tools: { ...buildTools(args, config, resolved.nestedModel, resolved.providerTools), ...web.tools },
    system: buildChatSystemPrompt(resolved.transport, web.guidance),
  }
}

/** 当轮消息：历史前缀 + 挂在末尾的时间和行情。 */
async function buildTurnModelMessages(
  args: ChatResilienceArgs,
  resolved: ReturnType<typeof resolveChatLanguageModel>,
  tools: any,
  sessionClockContext: string,
  marketWatchContext: string,
) {
  const recentMessages = removeSupersededToolApprovals(args.messages.slice(-40))
  const normalizedMessages = resolved.transport === 'chat'
    ? sanitizeMessagesForChatTransport(recentMessages)
    : recentMessages
  const modelMessages = await convertToModelMessages(normalizedMessages, {
    tools,
    ignoreIncompleteToolCalls: true,
  })
  // 时间与行情都作为当轮额外 user 消息挂在末尾，不改写 system / 历史前缀。
  // 时间每轮都变，写进 system 等于每轮击穿 prompt cache。
  return appendMarketWatchModelMessage(
    appendMarketWatchModelMessage(modelMessages, sessionClockContext),
    marketWatchContext,
  )
}

async function runChatAttempt(args: ChatResilienceArgs, config: ChatModelConfig, marketWatchContext: string, sessionClockContext: string): Promise<void> {
  writeRunEvent(args, { type: 'model_started', label: `开始使用 ${config.model}` })
  writeStageProgress(args.writer, { stage: 'model', state: 'started', message: '正在分析', model: config.model })
  const startedAt = Date.now()
  let succeeded = false
  let outputStarted = false
  try {
    const { resolved, tools, system } = prepareReadingRoomAttempt(args, config)
    let modelMessages = await buildTurnModelMessages(args, resolved, tools, sessionClockContext, marketWatchContext)
    let continuationCount = 0
    let totalSteps = 0
    let segmentIndex = 0
    let finalFinishReason = 'stop'

    while (true) {
      const remainingSteps = CHAT_MAX_TOTAL_STEPS - totalSteps
      if (remainingSteps <= 0) throw new Error(continuationLimitMessage('step-limit'))
      const segmentMaxSteps = Math.min(CHAT_MAX_STEPS, remainingSteps)
      
      const segment = await runChatSegment(
        args,
        system,
        modelMessages,
        tools,
        segmentMaxSteps,
        segmentIndex,
        resolved,
      )

      if (segment.outputStarted) {
        outputStarted = true
      }

      totalSteps += segment.steps.length
      finalFinishReason = segment.finishReason
      
      const lastStep = segment.steps.at(-1)
      const decision = decideAgentLoop({
        finishReason: segment.finishReason,
        stepCount: segment.steps.length,
        maxSteps: segmentMaxSteps,
        hasToolCalls: Boolean(lastStep?.toolCalls.length),
        hasToolApproval: segment.hasToolApproval,
        hasIncompleteToolCall: segment.hasIncompleteToolCall,
      })

      if (decision.kind === 'error') throw new Error(decision.message)
      if (decision.kind === 'continue') {
        if (continuationCount >= CHAT_MAX_AUTO_CONTINUATIONS || totalSteps >= CHAT_MAX_TOTAL_STEPS) {
          throw new Error(continuationLimitMessage(decision.reason))
        }
        if (!segment.responseMessages.length) throw new Error(continuationLimitMessage(decision.reason))
        modelMessages = [
          ...modelMessages,
          ...(segment.responseMessages as typeof modelMessages),
          { role: 'user', content: CHAT_CONTINUATION_PROMPT },
        ]
        continuationCount += 1
        segmentIndex += 1
        writeRunEvent(args, {
          type: 'agent_continuation',
          label: decision.reason === 'output-length' ? '回答达到单段上限，继续生成' : '工具步骤达到单段上限，继续执行',
        })
        continue
      }
      break
    }
    args.writer.write({ type: 'finish', finishReason: finalFinishReason } as never)
    succeeded = true
  } catch (error) {
    throw Object.assign(error instanceof Error ? error : new Error(String(error)), {
      outputStarted: outputStarted || Boolean((error as { outputStarted?: boolean })?.outputStarted),
    })
  } finally {
    writeStageProgress(args.writer, { stage: 'model', state: 'completed', success: succeeded, model: config.model })
    writeRunEvent(args, { type: succeeded ? 'model_completed' : 'model_failed', label: succeeded ? '模型分析完成' : '模型分析失败' })
    recordModelUsage(args.env, {
      lane: 'chat',
      provider: config.provider,
      model: config.model,
      success: succeeded,
      durationMs: Date.now() - startedAt,
    })
  }
}

function flushChunks(writer: ChatResilienceArgs['writer'], chunks: UIMessageChunk[]): void {
  while (chunks.length > 0) writer.write(chunks.shift() as never)
}

function isVisibleChatChunk(chunk: UIMessageChunk): boolean {
  return chunk.type === 'text-start' || chunk.type === 'text-delta' || chunk.type === 'reasoning-start' || chunk.type === 'reasoning-delta' || chunk.type === 'tool-input-start' || chunk.type === 'tool-input-available' || chunk.type === 'tool-input-error' || chunk.type === 'tool-output-available' || chunk.type === 'tool-output-error' || chunk.type === 'tool-approval-request'
}

function writeModelStatus(writer: ChatResilienceArgs['writer'], status: { phase: 'retrying' | 'fallback'; model: string; attempt: number; nextModel?: string }): void {
  writer.write({ type: 'data-model-status', data: { kind: 'model', ...status }, transient: true } as never)
}

function writeStageProgress(
  writer: ChatResilienceArgs['writer'],
  progress: { stage: 'model'; state: 'started' | 'completed'; message?: string; success?: boolean; model: string },
): void {
  writer.write({ type: 'data-stage-progress', data: { kind: 'stage', ...progress }, transient: true } as never)
}

function writeMarketWatchStatus(writer: ChatResilienceArgs['writer'], snapshot: MarketWatchSnapshot): void {
  writer.write({ type: 'data-market-watch', data: snapshot, transient: true } as never)
}

function writeChunkRunEvent(args: ChatResilienceArgs, chunk: UIMessageChunk): void {
  if (chunk.type === 'tool-input-start') {
    writeRunEvent(args, { type: 'tool_started', label: `读取 ${chunk.toolName}`, toolName: chunk.toolName })
  } else if (chunk.type === 'tool-output-available') {
    writeRunEvent(args, { type: 'tool_completed', label: '数据读取完成', toolCallId: chunk.toolCallId })
  } else if (chunk.type === 'tool-output-error') {
    writeRunEvent(args, { type: 'tool_failed', label: '数据读取失败', toolCallId: chunk.toolCallId })
  } else if (chunk.type === 'text-start') {
    writeRunEvent(args, { type: 'answer_started', label: '开始生成结论' })
  }
}

function writeRunEvent(
  args: ChatResilienceArgs,
  event: { type: string; label: string; toolName?: string; toolCallId?: string },
): void {
  args.sequence += 1
  args.writer.write({
    type: 'data-run-event',
    data: {
      runId: args.runId,
      sequence: args.sequence,
      type: event.type,
      label: event.label,
      toolName: event.toolName,
      toolCallId: event.toolCallId,
      timestamp: new Date().toISOString(),
    },
    transient: true,
  } as never)
}

function isRetryableModelError(error: unknown): boolean {
  const status = providerStatusCode(error)
  if (status == null) return true
  return status === 408 || status === 409 || status === 429 || status >= 500
}

async function waitForRetry(attempt: number, signal: AbortSignal): Promise<void> {
  await new Promise<void>((resolve, reject) => {
    const timer = setTimeout(resolve, attempt * 350)
    signal.addEventListener('abort', () => { clearTimeout(timer); reject(signal.reason) }, { once: true })
  })
}

async function fetchLatestReviewDepth(): Promise<string | null> {
  const sec = await fetchKplSectors().catch(() => null)
  const reviewDate = sec?.date && /^\d{4}-\d{2}-\d{2}$/.test(sec.date) ? sec.date : undefined
  if (!reviewDate) return null
  const d = await fetchKplDepthInsight(reviewDate).catch(() => null)
  if (!d) return null
  const volYi = d.volumeWan > 0 ? (d.volumeWan / 10000).toFixed(0) : ''
  const deltaYi = d.volumeWan > 0 && d.prevVolumeWan > 0 ? ((d.volumeWan - d.prevVolumeWan) / 10000).toFixed(0) : ''
  const lines = [
    `【上一复盘日收盘情绪（来源：开盘啦 · ${d.date || reviewDate}）】`,
    `收盘广度：上涨 ${d.up} / 下跌 ${d.down} · 实际涨停 ${d.actualLimitUp} / 实际跌停 ${d.actualLimitDown}${d.sign ? ` · ${d.sign}` : ''}`,
  ]
  if (volYi) lines.push(`两市成交额：${volYi}亿${deltaYi ? `（较前日 ${Number(deltaYi) >= 0 ? '+' : ''}${deltaYi}亿）` : ''}`)
  const expr = d.expression
  if (expr) {
    lines.push(
      `涨停生态：炸板率 ${expr.brokenRate.toFixed(1)}% · 二板晋级率 ${expr.secondRate.toFixed(1)}% · 三板晋级率 ${expr.thirdRate.toFixed(1)}%`,
      `溢价反馈：昨涨停 ${expr.prevLimitUpPerf >= 0 ? '+' : ''}${expr.prevLimitUpPerf.toFixed(2)}% · 昨连板 ${expr.prevContPerf >= 0 ? '+' : ''}${expr.prevContPerf.toFixed(2)}% · 昨破板 ${expr.prevBrokenPerf >= 0 ? '+' : ''}${expr.prevBrokenPerf.toFixed(2)}%`,
      `梯队结构：首板 ${expr.firstBoard} / 2板 ${expr.secondBoard} / 3板 ${expr.thirdBoard} / 高度板 ${expr.highBoard}${expr.comment ? `（${expr.comment}）` : ''}`,
    )
  }
  return lines.join('\n')
}

async function fetchLiveCnOverview(marketDsn?: string): Promise<{ text: string | null; tradingOpen: boolean }> {
  const [mood, sh, sz, cy, review, water, anomaly, rotation, broadEtf] = await Promise.all([
    fetchKplMood().catch(() => null),
    fetchKplIndexIntraday('SH000001').catch(() => null),
    fetchKplIndexIntraday('SZ399001').catch(() => null),
    fetchKplIndexIntraday('SZ399006').catch(() => null),
    fetchLatestReviewDepth().catch(() => null),
    marketDsn ? fetchCnWaterLevel(marketDsn).catch(() => null) : Promise.resolve(null),
    marketDsn ? fetchCnAnomalyMonitor(marketDsn).catch(() => null) : Promise.resolve(null),
    fetchCnThemeRotation().catch(() => null),
    marketDsn ? fetchBroadEtfFlow(marketDsn).catch(() => null) : Promise.resolve(null),
  ])
  const blocks: string[] = []
  const liveLines: string[] = []
  if (mood) {
    const volYi = mood.volumeWan > 0 ? (mood.volumeWan / 10000).toFixed(0) : ''
    const deltaYi = mood.volumeWan > 0 && mood.prevVolumeWan > 0 ? ((mood.volumeWan - mood.prevVolumeWan) / 10000).toFixed(0) : ''
    const deltaStr = deltaYi ? `（较昨日同期 ${Number(deltaYi) >= 0 ? '+' : ''}${deltaYi}亿）` : ''
    liveLines.push(`【A股实时/竞价快照（来源：开盘啦 · ${mood.tradingOpen ? '交易时段' : '盘前/非开盘时段'}）】`)
    liveLines.push(`实时广度：上涨 ${mood.up} / 下跌 ${mood.down}（涨跌比 ${mood.ratio.toFixed(2)}）· 涨停 ${mood.limitUp} / 跌停 ${mood.limitDown}`)
    if (volYi) liveLines.push(`两市成交额：${volYi}亿${deltaStr}`)
  }
  const idxLines: string[] = []
  for (const [label, s] of [['上证指数', sh], ['深证成指', sz], ['创业板指', cy]] as const) {
    const tail = s?.points[s.points.length - 1]
    if (!s || !tail || s.preclose <= 0) continue
    const pct = (tail.price / s.preclose - 1) * 100
    idxLines.push(`- ${label}：${tail.price.toFixed(2)} (${pct >= 0 ? '+' : ''}${pct.toFixed(2)}%，昨收 ${s.preclose.toFixed(2)}，更新 ${s.date || '最新'} ${tail.time})`)
  }
  if (idxLines.length) {
    if (!liveLines.length) liveLines.push('【A股实时/竞价快照（来源：开盘啦）】')
    liveLines.push('实时指数：', ...idxLines)
  }
  if (liveLines.length) blocks.push(liveLines.join('\n'))
  const checkup: string[] = []
  if (water) {
    checkup.push(
      `① 全市场平均股价：${water.avgPrice.toFixed(2)} 元（近250日通道位置 ${water.channelPosPct}% · 历史分位 ${water.percentile250}%，样本 ${water.sampleSize} 只）`,
      `② 中期均线广度：站上 MA20 占比 ${water.aboveMa20Pct}% · 站上 MA60 占比 ${water.aboveMa60Pct}%`,
    )
  }
  if (anomaly && anomaly.total > 0) {
    const c = anomaly.counts
    checkup.push(`③ 交易所异动监控（${anomaly.total}只热门股）：已触严重 ${c.severe_hit} · 严重预警 ${c.severe_warn} · 已触普通 ${c.normal_hit} · 临界 ${c.near_normal}`)
  }
  if (rotation) {
    const up = rotation.heating.slice(0, 3).map((x) => `${x.sector}(${x.statusLabel}+${x.delta})`).join('、') || '无'
    const dn = rotation.cooling.slice(0, 3).map((x) => `${x.sector}(${x.delta})`).join('、') || '无'
    checkup.push(`④ 主线轮动（${rotation.prevDate}→${rotation.currDate}）：升温 [${up}] ｜ 退潮 [${dn}]`)
  }
  if (broadEtf?.items.length) {
    const etfStr = broadEtf.items.slice(0, 4).map((e) => `${e.name}${e.pctChg >= 0 ? '+' : ''}${e.pctChg}%/量比${e.volRatio20d}x`).join(' · ')
    checkup.push(`⑤ 核心宽基 ETF 动向（${broadEtf.date}）：${etfStr}`)
  }
  if (checkup.length) {
    blocks.push(['【A股多维度收盘体检表（客观数字口径）】', ...checkup].join('\n'))
  }
  if (review) blocks.push(review)
  return { text: blocks.length ? blocks.join('\n\n') : null, tradingOpen: Boolean(mood?.tradingOpen) }
}

function curSym(raw: unknown): string {
  const c = String(raw || 'CNY').toUpperCase()
  return c === 'USD' ? '$' : c === 'HKD' ? 'HK$' : '¥'
}

async function execViewAllPortfolios(deps: ToolDeps, userId: string, market?: 'cn' | 'us' | 'hk' | 'all' | null): Promise<string> {
  const baseId = `USER_LIVE:${userId}`
  const targetCur = market === 'cn' ? 'CNY' : market === 'us' ? 'USD' : market === 'hk' ? 'HKD' : null
  const [pfResult, posResult] = await Promise.all([
    deps.supabase
      .from('portfolios')
      .select('portfolio_id, label, currency, free_cash')
      .or(`portfolio_id.eq.${baseId},portfolio_id.like.${baseId}:%`),
    deps.supabase
      .from('portfolio_positions')
      .select('portfolio_id, code, name, shares, cost_price, buy_dt, stop_loss')
      .or(`portfolio_id.eq.${baseId},portfolio_id.like.${baseId}:%`),
  ])
  const portfolios = (pfResult.data || []).filter((pf) => {
    if (!targetCur) return true
    return String(pf.currency || 'CNY').toUpperCase() === targetCur
  })
  const positions = posResult.data || []
  if (!portfolios.length) {
    return targetCur ? `当前没有 ${targetCur} 账户记录。` : (positions.length ? '' : execViewPortfolio(deps, userId))
  }
  const byPid = new Map<string, typeof positions>()
  for (const p of positions) {
    const pid = String(p.portfolio_id || baseId)
    const arr = byPid.get(pid) ?? []
    arr.push(p)
    byPid.set(pid, arr)
  }
  const ordered = [...portfolios].sort((a, b) => Number(b.portfolio_id === baseId) - Number(a.portfolio_id === baseId))
  const blocks: string[] = []
  for (const pf of ordered) {
    const pid = String(pf.portfolio_id)
    const label = String(pf.label || (pid === baseId ? '默认账户' : pid.slice(baseId.length + 1)))
    const cur = String(pf.currency || 'CNY').toUpperCase()
    const sym = curSym(cur)
    const cash = Number(pf.free_cash || 0)
    const list = byPid.get(pid) ?? []
    const totalCost = list.reduce((s, p) => s + Number(p.shares || 0) * Number(p.cost_price || 0), 0)
    const lines = list.map((p) => {
      const sl = p.stop_loss ? ` | 止损${sym}${Number(p.stop_loss).toFixed(2)}` : ''
      return `- ${p.code} ${p.name || ''} | ${p.shares}股 | 成本${sym}${Number(p.cost_price).toFixed(2)} | 建仓${p.buy_dt || '未知'}${sl}`
    })
    blocks.push([
      `【账户：${label}（${cur}）】持仓 ${list.length} 只 | 可用资金 ${sym}${cash.toLocaleString()} | 持仓成本合计 ${sym}${totalCost.toLocaleString(undefined, { maximumFractionDigits: 2 })}`,
      ...(lines.length ? lines : ['- 当前无持仓']),
    ].join('\n'))
  }
  const note = targetCur ? `仅列示 ${targetCur} 账户持仓。` : '注：不同货币账户分别列示，切勿直接将人民币与美元金额相加。'
  return [note, '', ...blocks].join('\n')
}

function buildReadTools(deps: ToolDeps, userId: string, model: unknown, marketDsn?: string) {
  return {
    search_stock: tool({ description: '搜索股票，支持代码或名称。', inputSchema: z.object({ query: z.string() }), execute: ({ query }) => execSearchStock(deps, userId, query) }),
    view_portfolio: tool({
      description: '查看用户证券账户持仓、可用资金与货币单位；market 传 cn 只看人民币 A 股账户，传 us 只看美元美股账户，传 hk 只看港币账户，不传看全部账户。',
      inputSchema: z.object({ market: z.enum(['cn', 'us', 'hk', 'all']).nullable().optional() }),
      execute: ({ market }) => execViewAllPortfolios(deps, userId, market),
    }),
    market_overview: tool({
      description: '查看当前/最新大盘行情信号（A股自动附带实时/竞价快照、上一复盘日收盘情绪与涨停生态、隔夜美股参考以及日线历史结构）；market 选 cn 看 A 股，选 us 看美股(SPY/QQQ/IWM)，默认 cn。',
      inputSchema: z.object({ market: z.enum(['cn', 'us']).nullable().optional() }),
      execute: async ({ market }) => {
        const m = market ?? 'cn'
        if (m === 'us') return execMarketOverview(deps, 'us')
        const [live, daily, usCue] = await Promise.all([
          fetchLiveCnOverview(marketDsn).catch(() => ({ text: null, tradingOpen: false })),
          execMarketOverview(deps, 'cn'),
          execMarketOverview(deps, 'us').catch(() => ''),
        ])
        const sections: string[] = []
        if (live.text) sections.push(live.text)
        if (!live.tradingOpen && usCue && !usCue.includes('暂无')) {
          sections.push(`【隔夜美股参考（SPY/QQQ/IWM）】\n${usCue}`)
        }
        sections.push(`【日线历史结构（PostgreSQL，供威科夫波段参考）】\n${daily}`)
        return sections.join('\n\n')
      },
    }),
    market_history: tool({ description: '回看大盘指数过去N个交易日K线，分析量价关系和威科夫阶段。A股支持 sse/csi300/szse/chinext，美股支持 spy/qqq/iwm。', inputSchema: z.object({ days: z.number().nullable(), index: z.enum(['sse', 'csi300', 'szse', 'chinext', 'spy', 'qqq', 'iwm']).nullable() }), execute: ({ days, index }) => execMarketHistory(deps, userId, model, days ?? 100, index ?? 'sse') }),
    stock_news: tool({ description: 'A股个股近期消息（东方财富），用于核证量价结构判断。两条模型通道都可用，不依赖服务端联网检索。', inputSchema: z.object({ code: z.string(), name: z.string().nullable(), limit: z.number().nullable() }), execute: ({ code, name, limit }) => execStockNews(deps, code, name, limit ?? 12) }),
    query_recommendations: tool({ description: '查询形态复盘记录；market 选 cn 看 A 股，选 us 看美股，默认 cn。', inputSchema: z.object({ limit: z.number(), market: z.enum(['cn', 'us']).nullable() }), execute: ({ limit, market }) => execQueryRecommendations(deps, limit, market ?? 'cn') }),
    query_attribution: tool({ description: '查询策略归因治理器、operator_summary、latest_policy_display、latest_execution_summary、promotion_checklist 和 latest_operations；market 选 cn 看 A 股，选 us 看美股，默认 cn。', inputSchema: z.object({ limit: z.number(), market: z.enum(['cn', 'us']).nullable().optional() }), execute: ({ limit, market }) => execQueryAttribution(deps, limit, market ?? 'cn') }),
    screen_value_stocks: tool({
      description: '运行 A 股基本面价值质量选股（行业差异化 PR 估值 + Piotroski F-Score + 3年现金流含金量 + 实盘风控预警），返回 Top 10 高性价比价值标的。',
      inputSchema: z.object({}),
      execute: async () => {
        const res = await fetchCnValueScreen(false)
        if (!res.picks.length) return '当前未筛出符合条件的基本面价值质量标的。'
        const lines = res.picks.map((p, i) =>
          `${i + 1}. ${p.code} ${p.name}（${p.industry}${p.isCyclical ? '·周期' : ''}）| 现价 ${p.price} | PR=${p.prEff} | PE=${p.peTtm} ROE=${p.roe}%${p.min5Roe !== undefined ? `(5年最低${p.min5Roe}%)` : ''} | F-Score=${p.fScore ?? '-'}/9 | 3年现金流=${p.ocfNi3yOk ? '达标' : '未达标'}${p.riskFlags.length ? ` | ⚠ ${p.riskFlags[0]}` : ''}`,
        )
        return [`【A股基本面价值质量选股 · ${res.asOf}（细筛 ${res.scanned} → 达标 ${res.qualified} 只）】`, ...lines].join('\n')
      },
    }),
  }
}

function buildAnalysisTools(deps: ToolDeps, userId: string, config: LLMToolConfig, model: unknown) {
  return {
    analyze_stock: tool({ description: '对单只股票做威科夫深度诊断。', inputSchema: z.object({ code: z.string(), name: z.string().nullable() }), outputSchema: ANALYZE_STOCK_OUTPUT_SCHEMA, execute: ({ code, name }) => execAnalyzeStock(deps, userId, config, model, code, name) }),
    screen_stocks: tool({ description: '查看最新一期漏斗选股结果；market 选 cn 看 A 股，选 us 看美股，默认 cn。', inputSchema: z.object({ market: z.enum(['cn', 'us']).nullable() }), outputSchema: SCREEN_RESULT_OUTPUT_SCHEMA, execute: ({ market }) => execScreenStocks(deps, market ?? 'cn') }),
    generate_ai_report: tool({ description: '为指定股票生成威科夫深度研报。', inputSchema: z.object({ codes: z.array(z.string()) }), execute: ({ codes }) => execGenerateAiReport(deps, userId, config, model, codes) }),
    generate_strategy_decision: tool({ description: '基于当前持仓和市场状态给出操作建议。', inputSchema: z.object({}), outputSchema: STRATEGY_DECISION_OUTPUT_SCHEMA, execute: () => execStrategyDecision(deps, userId, model) }),
    intraday_analysis: tool({ description: '盘中多周期分析。', inputSchema: z.object({ code: z.string() }), execute: ({ code }) => execIntradayAnalysis(deps, userId, code) }),
  }
}

function normalizeTargetUrl(raw: string): URL | null {
  try {
    const url = new URL(raw)
    return ALLOWED_TARGET_ORIGINS.has(url.origin) ? url : null
  } catch {
    return null
  }
}

function forwardProxyHeaders(headers: HeadersInit | undefined): Headers {
  const source = new Headers(headers)
  const forwarded = new Headers()
  for (const key of ['authorization', 'content-type', 'accept', 'x-api-key', 'anthropic-version']) {
    const value = source.get(key)
    if (value) forwarded.set(key, value)
  }
  forwarded.set('user-agent', 'wyckoff-agent/1.0')
  return forwarded
}

function isOneRouteChatCompletion(url: string): boolean {
  try {
    const target = new URL(url)
    return ONE_ROUTE_ORIGINS.has(target.origin) && target.pathname.endsWith('/chat/completions')
  } catch {
    return false
  }
}

function isSseResponse(response: Response): boolean {
  return /\btext\/event-stream\b/i.test(response.headers.get('content-type') || '')
}

function patchOneRouteBody(body: BodyInit | null | undefined): BodyInit | null | undefined {
  if (typeof body !== 'string') return body
  try {
    const payload = JSON.parse(body) as Record<string, unknown>
    delete payload.stream_options
    return JSON.stringify(payload)
  } catch {
    return body
  }
}

function normalizeStreamError(error: unknown): string {
  const message = error instanceof Error ? error.message : String(error)
  if (/Tool results? (are|is) missing for tool calls?/i.test(message)) {
    return '上一次工具调用被中断，请重新发送当前问题。'
  }
  const statusCode = providerStatusCode(error)
  if (statusCode === 503 || /Service temporarily unavailable/i.test(message)) {
    return '模型服务暂时不可用（上游 503）。请稍后重试，或在设置里切换到其他可用模型。'
  }
  if (statusCode === 401 || statusCode === 403) {
    return '模型服务鉴权失败，请检查设置页里的模型 API Key。'
  }
  if (statusCode === 404) {
    return '模型服务找不到当前模型，请检查设置页里的模型名称。'
  }
  return message
}

function providerStatusCode(error: unknown): number | null {
  if (!error || typeof error !== 'object') return null
  const value = error as { statusCode?: unknown; status?: unknown; response?: { status?: unknown } }
  for (const candidate of [value.statusCode, value.status, value.response?.status]) {
    const direct = Number(candidate)
    if (Number.isFinite(direct)) return direct
  }
  const lastError = (error as { lastError?: unknown }).lastError
  if (lastError && typeof lastError === 'object') {
    const nestedValue = lastError as { statusCode?: unknown; status?: unknown; response?: { status?: unknown } }
    for (const candidate of [nestedValue.statusCode, nestedValue.status, nestedValue.response?.status]) {
      const nested = Number(candidate)
      if (Number.isFinite(nested)) return nested
    }
  }
  return null
}
