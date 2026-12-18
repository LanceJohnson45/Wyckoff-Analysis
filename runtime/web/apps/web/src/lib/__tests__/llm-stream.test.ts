import { afterEach, describe, expect, it, vi } from 'vitest'
import { streamLLMResponse, streamLLMResponseWithFallback } from '../llm-stream'
import type { LLMConfig } from '../chat-agent'

function sseResponse(lines: string[]): Response {
  const stream = new ReadableStream<Uint8Array>({
    start(controller) {
      const encoder = new TextEncoder()
      controller.enqueue(encoder.encode(lines.join('\n')))
      controller.close()
    },
  })
  return new Response(stream, { status: 200, headers: { 'content-type': 'text/event-stream' } })
}

function fetchCall(): [string, RequestInit] {
  const mock = vi.mocked(fetch)
  return mock.mock.calls[0] as [string, RequestInit]
}

const auth = vi.hoisted(() => ({ userId: 'owner-1' }))

afterEach(() => {
  auth.userId = 'owner-1'
  vi.unstubAllGlobals()
})

vi.mock('../supabase', () => ({ supabase: { auth: { getSession: async () => ({ data: { session: { access_token: 'owner', user: { id: auth.userId } } } }) } } }))

describe('streamLLMResponse', () => {
  it('sends personal reports to the same origin with session authorization only', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(sseResponse(['data: {"choices":[{"delta":{"content":"ok"}}]}', 'data: [DONE]', ''])))
    const config: LLMConfig = { scene: 'battle', api_key: '', model: 'compare', base_url: 'https://models.example.org/v1' }
    expect(await streamLLMResponse(config, [{ role: 'user', content: 'hi' }])).toBe('ok')
    const [url, init] = fetchCall()
    expect(url).toBe('/api/reports/battle')
    expect(init.headers).toEqual({ 'Content-Type': 'application/json', Authorization: 'Bearer owner', 'X-Report-ID': expect.any(String) })
    expect(JSON.parse(String(init.body))).toMatchObject({ model: 'compare', stream: true })
  })

  it('reuses report cache sessions and isolates users, scenes, models and gateways', async () => {
    const send = vi.fn<typeof fetch>().mockImplementation(async () => sseResponse(['data: {"choices":[{"delta":{"content":"ok"}}]}', '']))
    vi.stubGlobal('fetch', send)
    const config: LLMConfig = { scene: 'analysis', provider: 'openai', api_key: '', model: 'gemini-4-argon', base_url: 'https://opencode.ai/inference/go/openai/v1' }
    const call = (choice = config, content = '证据') => streamLLMResponse(choice, [{ role: 'user', content }])
    await call(); await call(config, '新证据')
    await call({ ...config, scene: 'battle' }); await call({ ...config, model: 'other' })
    await call({ ...config, base_url: 'https://models.example.org/v1' }); await call({ ...config, provider: 'gemini' })
    auth.userId = 'owner-2'; await call()
    const ids = send.mock.calls.map(([, init]) => new Headers(init?.headers).get('X-Report-ID'))
    expect(ids[0]).toBe(ids[1])
    expect(new Set([ids[0], ...ids.slice(2)]).size).toBe(6)
    expect(JSON.parse(String(send.mock.calls[1]?.[1]?.body)).messages).toEqual([{ role: 'user', content: '新证据' }])
    expect(ids.every(id => id && !id.includes('owner-'))).toBe(true)
  })
  it('streams OpenAI-compatible chat completions', async () => {
    const config: LLMConfig = {
      api_key: 'openai-key',
      model: 'gpt-test',
      base_url: 'https://api.openai.com/v1',
      protocol: 'openai',
    }
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(sseResponse([
      'data: {"choices":[{"delta":{"content":"hello"}}]}',
      'data: {"choices":[{"delta":{"content":" world"}}]}',
      'data: [DONE]',
      '',
    ])))

    const result = await streamLLMResponse(config, [{ role: 'user', content: 'hi' }])
    const [url, init] = fetchCall()

    expect(result).toBe('hello world')
    expect(url).toBe('/api/llm-proxy/chat/completions')
    expect(init.headers).toMatchObject({
      Authorization: 'Bearer openai-key',
      'X-Target-URL': 'https://api.openai.com/v1',
    })
    expect(JSON.parse(String(init.body))).toMatchObject({ model: 'gpt-test', stream: true })
  })

  it('retries the original request with more budget after a reasoning-only limit', async () => {
    const config: LLMConfig = {
      provider: 'deepseek',
      api_key: 'deepseek-key',
      model: 'deepseek-v4-flash',
      base_url: 'https://api.deepseek.com/v1',
      protocol: 'openai',
    }
    const fetchMock = vi.fn()
      .mockResolvedValueOnce(sseResponse([
        'data: {"choices":[{"delta":{"reasoning_content":"推理中"},"finish_reason":null}]}',
        'data: {"choices":[{"delta":{},"finish_reason":"length"}]}',
        'data: [DONE]',
      ]))
      .mockResolvedValueOnce(sseResponse([
        'data: {"choices":[{"delta":{"content":"完整正文"},"finish_reason":null}]}',
        'data: {"choices":[{"delta":{},"finish_reason":"stop"}]}',
        'data: [DONE]',
      ]))
    vi.stubGlobal('fetch', fetchMock)

    const result = await streamLLMResponse(config, [{ role: 'user', content: '分析' }], { maxTokens: 4000 })
    const firstBody = JSON.parse(String(fetchMock.mock.calls[0]?.[1]?.body))
    const secondBody = JSON.parse(String(fetchMock.mock.calls[1]?.[1]?.body))

    expect(result).toBe('完整正文')
    expect(firstBody).toMatchObject({
      max_tokens: 12000,
      thinking: { type: 'enabled' },
      reasoning_effort: 'low',
    })
    expect(firstBody).not.toHaveProperty('temperature')
    expect(secondBody.max_tokens).toBe(24000)
    expect(secondBody.messages).toEqual([{ role: 'user', content: '分析' }])
  })

  it('continues from visible DeepSeek text without replaying ignored reasoning', async () => {
    const config: LLMConfig = {
      provider: 'deepseek', api_key: 'deepseek-key', model: 'deepseek-v4-flash',
      base_url: 'https://api.deepseek.com/v1', protocol: 'openai',
    }
    const fetchMock = vi.fn()
      .mockResolvedValueOnce(sseResponse([
        'data: {"choices":[{"delta":{"reasoning_content":"内部推理"}}]}',
        'data: {"choices":[{"delta":{"content":"第一段"}}]}',
        'data: {"choices":[{"delta":{},"finish_reason":"length"}]}',
      ]))
      .mockResolvedValueOnce(sseResponse([
        'data: {"choices":[{"delta":{"content":"第二段"}}]}',
        'data: {"choices":[{"delta":{},"finish_reason":"stop"}]}',
      ]))
    vi.stubGlobal('fetch', fetchMock)

    await expect(streamLLMResponse(config, [{ role: 'user', content: '分析' }])).resolves.toBe('第一段第二段')
    const secondBody = JSON.parse(String(fetchMock.mock.calls[1]?.[1]?.body))

    expect(secondBody.max_tokens).toBe(24000)
    expect(secondBody.messages.at(-2)).toEqual({ role: 'assistant', content: '第一段' })
    expect(secondBody.messages.at(-1)).toEqual(expect.objectContaining({ role: 'user' }))
  })

  it('continues on length for OpenAI-compatible models with higher token budget', async () => {
    const config: LLMConfig = {
      api_key: 'openai-key', model: 'gemini-4-neon', base_url: 'https://api.openai.com/v1', protocol: 'openai',
    }
    const fetchMock = vi.fn()
      .mockResolvedValueOnce(sseResponse([
        'data: {"choices":[{"delta":{"content":"已有正文"}}]}',
        'data: {"choices":[{"delta":{},"finish_reason":"length"}]}',
      ]))
      .mockResolvedValueOnce(sseResponse([
        'data: {"choices":[{"delta":{"content":"，后续补全"},"finish_reason":"stop"}]}',
      ]))
    vi.stubGlobal('fetch', fetchMock)

    await expect(streamLLMResponse(config, [{ role: 'user', content: '分析' }])).resolves.toBe('已有正文，后续补全')
    expect(fetchMock).toHaveBeenCalledTimes(2)
    const firstBody = JSON.parse(String(fetchMock.mock.calls[0]?.[1]?.body))
    const secondBody = JSON.parse(String(fetchMock.mock.calls[1]?.[1]?.body))
    expect(firstBody.max_tokens).toBe(16384)
    expect(secondBody.max_tokens).toBe(32768)
  })

  it.each(['https://generativelanguage.googleapis.com/v1beta/openai', 'https://opencode.ai/inference/go/openai/v1'])(
    'tunes only a Google direct report at %s', async base_url => {
      const config: LLMConfig = { provider: 'gemini', api_key: 'placeholder', model: 'gemini-3.8-flash', base_url }
      const fetchMock = vi.fn().mockResolvedValue(sseResponse(['data: {"choices":[{"delta":{"content":"完整正文"},"finish_reason":"stop"}]}']))
      vi.stubGlobal('fetch', fetchMock)
      const messages = [{ role: 'user' as const, content: '保留完整K线' }]
      await expect(streamLLMResponse(config, messages, { maxTokens: 4000 })).resolves.toBe('完整正文')
      const body = JSON.parse(String(fetchMock.mock.calls[0]?.[1]?.body))
      expect(body.messages).toEqual(messages)
      expect(body.max_tokens).toBe(4000)
      if (base_url.includes('googleapis.com')) {
        expect(body).toMatchObject({ reasoning_effort: 'low', stream_options: { include_usage: true } })
      } else {
        expect(body).not.toHaveProperty('reasoning_effort')
        expect(body).not.toHaveProperty('stream_options')
      }
    },
  )
  it('does not inject official fields into a DeepSeek-named proxy model', async () => {
    const config: LLMConfig = {
      provider: 'deepseek', api_key: 'proxy-key', model: 'deepseek-v4-flash',
      base_url: 'https://ark.cn-beijing.volces.com/api/v3', protocol: 'openai',
    }
    const fetchMock = vi.fn().mockResolvedValue(sseResponse([
      'data: {"choices":[{"delta":{"content":"代理正文"},"finish_reason":"stop"}]}',
    ]))
    vi.stubGlobal('fetch', fetchMock)

    await expect(streamLLMResponse(config, [{ role: 'user', content: '分析' }], { maxTokens: 3500 }))
      .resolves.toBe('代理正文')
    const body = JSON.parse(String(fetchMock.mock.calls[0]?.[1]?.body))
    expect(body.max_tokens).toBe(3500)
    expect(body).not.toHaveProperty('thinking')
    expect(body).not.toHaveProperty('reasoning_effort')
  })

  it('streams Anthropic messages through the proxy with Anthropic headers', async () => {
    const config: LLMConfig = {
      api_key: 'anthropic-key',
      model: 'claude-test',
      base_url: 'https://api.anthropic.com',
      protocol: 'anthropic',
    }
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(sseResponse([
      'event: content_block_delta',
      'data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"alpha"}}',
      'event: content_block_delta',
      'data: {"type":"content_block_delta","delta":{"type":"text_delta","text":" beta"}}',
      'data: [DONE]',
      '',
    ])))

    const result = await streamLLMResponse(config, [
      { role: 'system', content: 'system prompt' },
      { role: 'user', content: 'hi' },
    ])
    const [url, init] = fetchCall()
    const body = JSON.parse(String(init.body))

    expect(result).toBe('alpha beta')
    expect(url).toBe('/api/llm-proxy/v1/messages')
    expect(init.headers).toMatchObject({
      'x-api-key': 'anthropic-key',
      'anthropic-version': '2023-06-01',
      'X-Target-URL': 'https://api.anthropic.com',
    })
    expect(init.headers).not.toHaveProperty('Authorization')
    expect(body).toMatchObject({ model: 'claude-test', system: 'system prompt', stream: true })
    expect(body.messages).toEqual([{ role: 'user', content: 'hi' }])
  })

  it('flushes the final SSE line when the stream has no trailing newline', async () => {
    const config: LLMConfig = {
      api_key: 'anthropic-key',
      model: 'claude-test',
      base_url: 'https://api.anthropic.com',
      protocol: 'anthropic',
    }
    const onDelta = vi.fn()
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(sseResponse([
      'event: content_block_delta',
      'data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"last chunk"}}',
    ])))

    const result = await streamLLMResponse(config, [{ role: 'user', content: 'hi' }], { onDelta })

    expect(result).toBe('last chunk')
    expect(onDelta).toHaveBeenCalledWith('last chunk')
  })

  it('retries a transient model failure without duplicating streamed deltas', async () => {
    const config: LLMConfig = {
      api_key: 'openai-key',
      model: 'gpt-test',
      base_url: 'https://api.openai.com/v1',
      protocol: 'openai',
    }
    const fetchMock = vi.fn()
      .mockResolvedValueOnce(new Response(JSON.stringify({ error: { message: 'busy' } }), { status: 503 }))
      .mockResolvedValueOnce(sseResponse(['data: {"choices":[{"delta":{"content":"recovered"}}]}', 'data: [DONE]']))
    vi.stubGlobal('fetch', fetchMock)
    const onDelta = vi.fn()
    const onStatus = vi.fn()

    const result = await streamLLMResponseWithFallback([config], [{ role: 'user', content: 'hi' }], { onDelta, onStatus })

    expect(result).toBe('recovered')
    expect(fetchMock).toHaveBeenCalledTimes(2)
    expect(onDelta).toHaveBeenCalledTimes(1)
    expect(onStatus).toHaveBeenCalledWith(expect.objectContaining({ phase: 'retrying', attempt: 1 }))
  })
})
