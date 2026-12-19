import { createAnthropic } from '@ai-sdk/anthropic'
import { createOpenAI } from '@ai-sdk/openai'
import type { LanguageModel, ToolSet } from 'ai'
import {
  DEEPSEEK_AGENT_MAX_OUTPUT_TOKENS,
  DEEPSEEK_OFFICIAL_ORIGIN,
  deepSeekResponsesReasoningBody,
  deepSeekThinkingBody,
  isDeepSeekV4Model,
  isOfficialDeepSeek,
  resolveOfficialDeepSeekModel,
  type DeepSeekReasoningLevel,
} from '@wyckoff/shared'

export type ChatLanguageModelConfig = {
  provider: string
  model: string
  api_key: string
  base_url: string
  protocol?: 'openai' | 'anthropic'
  reasoning_level?: DeepSeekReasoningLevel
}

export type ResolvedChatLanguageModel = {
  model: LanguageModel
  nestedModel: LanguageModel
  providerTools: ToolSet
  transport: 'chat' | 'responses'
  maxOutputTokens?: number
}

export function supportsDeepSeekWebSearch(provider: string, model: string, baseUrl = ''): boolean {
  return isOfficialDeepSeek(provider, model, baseUrl)
}

/** DeepSeek Responses docs use root origin; chat completions keep `/v1`. */
export function deepSeekResponsesBaseUrl(chatBaseUrl: string): string {
  try {
    const url = new URL(chatBaseUrl)
    const path = url.pathname.replace(/\/+$/, '')
    if (path === '/v1' || path.endsWith('/v1')) {
      url.pathname = path.slice(0, -3) || '/'
      const trimmedPath = url.pathname.replace(/\/+$/, '')
      return trimmedPath && trimmedPath !== '/' ? `${url.origin}${trimmedPath}` : url.origin
    }
    return `${url.origin}${path || ''}`.replace(/\/+$/, '') || url.origin
  } catch {
    return DEEPSEEK_OFFICIAL_ORIGIN
  }
}

export function modelSessionFetch(send: typeof globalThis.fetch, session?: unknown): typeof globalThis.fetch {
  const id = typeof session === 'string' && /^[a-zA-Z0-9_-]{1,128}$/.test(session) ? session : crypto.randomUUID()
  return (input, init) => {
    const url = new URL(input instanceof Request ? input.url : input)
    if (url.hostname !== 'opencode.ai' || !url.pathname.startsWith('/inference/')) return send(input, init)
    const headers = new Headers(init?.headers)
    headers.set('user-agent', 'wyckoff-research/1.0')
    headers.set('x-opencode-session', id)
    return send(input, { ...init, headers })
  }
}

export function anthropicBaseUrl(raw: string): string {
  const base = raw.replace(/\/+$/, '')
  return base.endsWith('/v1') ? base : `${base}/v1`
}

export function resolveChatLanguageModel(
  config: ChatLanguageModelConfig,
  fetchImpl: typeof globalThis.fetch,
): ResolvedChatLanguageModel {
  if (config.protocol === 'anthropic') {
    const provider = createAnthropic({ apiKey: config.api_key, baseURL: anthropicBaseUrl(config.base_url), fetch: fetchImpl })
    const model = provider.chat(config.model)
    return { model, nestedModel: model, providerTools: {}, transport: 'chat' }
  }

  const resolvedConfig = resolveOfficialDeepSeekModel(config.provider, config.model, config.base_url)
  const modelName = resolvedConfig.model
  const nestedProvider = createOpenAI({
    apiKey: config.api_key,
    baseURL: config.base_url,
    fetch: fetchImpl,
  })
  const nestedModel = nestedProvider.chat(modelName)
  if (!supportsDeepSeekWebSearch(config.provider, modelName, config.base_url)) {
    return { model: nestedModel, nestedModel, providerTools: {}, transport: 'chat' }
  }

  const provider = createOpenAI({
    apiKey: config.api_key,
    baseURL: deepSeekResponsesBaseUrl(config.base_url),
    fetch: fetchImpl,
  })
  return {
    model: provider.responses(modelName),
    nestedModel,
    providerTools: { web_search: provider.tools.webSearch({}) } as ToolSet,
    transport: 'responses',
    maxOutputTokens: DEEPSEEK_AGENT_MAX_OUTPUT_TOKENS,
  }
}

export function patchDeepSeekApiBody(
  requestUrl: string,
  body: BodyInit | null | undefined,
  requestedLevel?: DeepSeekReasoningLevel,
): BodyInit | null | undefined {
  if (typeof body !== 'string') return body
  let url: URL
  try {
    url = new URL(requestUrl)
  } catch {
    return body
  }
  if (url.origin !== DEEPSEEK_OFFICIAL_ORIGIN) return body
  try {
    const parsed = JSON.parse(body) as Record<string, unknown>
    const resolved = resolveOfficialDeepSeekModel('deepseek', String(parsed.model || ''), requestUrl)
    if (!isDeepSeekV4Model(resolved.model)) return body
    const isResponses = url.pathname.endsWith('/responses')
    const reasoningLevel = requestedLevel || resolved.reasoningLevel || (isResponses ? 'high' : 'off')
    const patched: Record<string, unknown> = {
      ...parsed,
      model: resolved.model,
      ...(isResponses ? deepSeekResponsesReasoningBody(reasoningLevel) : deepSeekThinkingBody(reasoningLevel)),
    }
    if (isResponses) {
      delete patched.temperature
      delete patched.top_p
    }
    return JSON.stringify(patched)
  } catch {
    return body
  }
}
