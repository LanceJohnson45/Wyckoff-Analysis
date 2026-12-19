import { beforeEach, describe, expect, it, vi } from 'vitest'
import { chatRoutes } from './chat'
import { reportRoutes } from './model-report'
import { settingsRoutes } from './settings'

vi.mock('../middleware/planet-membership', () => ({ isActivePlanetMember: async () => false }))
const read = vi.hoisted(() => vi.fn())
vi.mock('@supabase/supabase-js', () => ({ createClient: () => ({
  auth: { getUser: async (id: string) => ({ data: { user: { id } } }) },
  from: () => ({ select: () => ({ eq: () => ({ single: read }) }) }),
}) }))
const endpoint = 'https://models.example.org/custom/v1'
const settings = {
  chat_provider: 'openai', openai_model: 'base', openai_api_key: 'provider-key', openai_base_url: endpoint,
  anthropic_api_key: 'other-key', anthropic_base_url: 'https://another.example.org/anthropic',
  custom_providers: { __scenes: {
    chat: { provider: 'openai', model: 'desk' }, analysis: { provider: 'openai', model: 'solo' },
    battle: { provider: 'openai', model: 'compare' }, portfolio: { provider: 'anthropic', model: 'risk' },
  } },
}
const send = vi.fn<typeof fetch>()
const env = { MODEL_FETCH: send, OWNER_USER_ID: 'owner', SUPABASE_URL: 'https://app.example.org', SUPABASE_ANON_KEY: 'test' }
const headers = { Authorization: 'Bearer owner', 'content-type': 'application/json' }
const chat = () => chatRoutes.request('/', {
  method: 'POST', headers,
  body: JSON.stringify({ messages: [{ id: 'm1', role: 'user', parts: [{ type: 'text', text: 'hello' }] }] }),
}, { ...env, CHAT_TOOL_APPROVAL_SECRET: 'test-secret-with-at-least-thirty-two-characters', CHAT_MIN_INTERVAL_MS: '1' })
const report = (scene: string, model: string) => reportRoutes.request(`/${scene}`, {
  method: 'POST', headers: { ...headers, 'X-Report-ID': 'test-session', 'X-Target-URL': 'https://ignored.example.org' },
  body: JSON.stringify({ model, messages: [{ role: 'user', content: 'hello' }], max_tokens: 300, api_key: 'discard' }),
}, env)

beforeEach(() => {
  send.mockReset()
  read.mockReset().mockResolvedValue({ data: settings })
})

describe('private model routing', () => {
  it('uses the chat override, keeps old settings, and does not return keys', async () => {
    const response = await chatRoutes.request('/config', { headers }, env)
    expect(await response.json()).toEqual({ configured: true, model: 'desk' })
    read.mockResolvedValueOnce({ data: { ...settings, custom_providers: null } })
    const old = await chatRoutes.request('/config?scene=analysis', { headers }, env)
    expect(await old.json()).toEqual({ configured: true, provider: 'openai', model: 'base', base_url: endpoint })
    expect(old.headers.get('cache-control')).toContain('no-store')
  })
  it.each([['analysis', 'solo'], ['battle', 'compare'], ['portfolio', 'risk']] as const)('uses the stored %s model and its own authorization', async (scene, model) => {
    send.mockResolvedValueOnce(new Response('data: hello\n\n', { headers: { 'content-type': 'text/event-stream', 'set-cookie': 'discard' } }))
    const result = await report(scene, model)
    expect(await result.text()).toContain('data: hello')
    expect(result.headers.get('set-cookie')).toBeNull()
    const [url, init] = send.mock.calls[0]!
    const anthropic = scene === 'portfolio'
    expect(url).toBe(anthropic ? 'https://another.example.org/anthropic/v1/messages' : `${endpoint}/chat/completions`)
    const auth = new Headers(init?.headers)
    expect(auth.get(anthropic ? 'x-api-key' : 'authorization')).toBe(anthropic ? 'other-key' : 'Bearer provider-key')
    expect(JSON.parse(String(init?.body))).toEqual({ model, stream: true, max_tokens: 300, messages: [{ role: 'user', content: 'hello' }] })
  })
  it('identifies this application and keeps the report session on the OpenCode gateway', async () => {
    read.mockResolvedValueOnce({ data: { ...settings, openai_base_url: 'https://opencode.ai/inference/go/openai/v1' } })
    send.mockResolvedValueOnce(new Response('data: ok', { headers: { 'content-type': 'text/event-stream' } }))
    await report('analysis', 'solo')
    const [url, init] = send.mock.calls[0]!
    expect(url).toBe('https://opencode.ai/inference/go/openai/v1/chat/completions')
    expect(new Headers(init?.headers).get('user-agent')).toBe('wyckoff-research/1.0')
    expect(new Headers(init?.headers).get('x-opencode-session')).toBe('test-session')
  })
  it('rejects unknown, unauthorized, stale or incomplete selections without switching providers', async () => {
    expect((await reportRoutes.request('/analysis', { method: 'POST' }, env)).status).toBe(401)
    expect((await report('chat', 'desk')).status).toBe(400)
    expect((await report('analysis', 'wrong')).status).toBe(409)
    read.mockResolvedValueOnce({ data: { ...settings, openai_api_key: '' } })
    expect((await report('analysis', 'solo')).status).toBe(400)
    expect(send).not.toHaveBeenCalled()
  })
  it.each([[401, '密钥'], [402, '余额'], [403, '权限'], [404, '模型 ID'], [429, '限流'], [503, '暂时不可用']] as const)(
    'preserves provider HTTP %i in a safe test result even behind an HTML gateway', async (status, hint) => {
      send.mockResolvedValueOnce(Response.json({ error: { message: 'private-secret', type: 'error' } }, { status }))
      const response = await settingsRoutes.request('/test-model', {
        method: 'POST', headers, body: JSON.stringify({ provider: 'openai', api_key: 'private-secret', model: 'solo', base_url: endpoint }),
      }, env)
      expect(response.status).toBe(422)
      const result = await response.json() as { ok: boolean; error: string }
      expect(result.ok).toBe(false)
      expect(result.error).toContain(`HTTP ${status}`)
      expect(result.error).toContain(hint)
      expect(result.error).not.toContain('private-secret')
    },
  )
  it('caps a failed Gemini chat turn at two HTTP requests rather than multiplying SDK retries', async () => {
    read.mockResolvedValue({ data: { ...settings, openai_model: 'gemini-3.8-flash', openai_base_url: 'https://generativelanguage.googleapis.com/v1beta/openai', custom_providers: null } })
    send.mockImplementation(async () => Response.json({ error: { message: 'Unavailable' } }, { status: 503 }))
    const result = await chat()
    expect(await result.text()).toContain('error')
    expect(send).toHaveBeenCalledTimes(2)
    expect(JSON.parse(String(send.mock.calls[0]?.[1]?.body))).toMatchObject({ reasoning_effort: 'low', stream: true, stream_options: { include_usage: true } })
  })
  it('does not retry after visible stream output even when the remaining stream fails', async () => {
    send.mockImplementation(async () => new Response([
      'data: {"choices":[{"index":0,"delta":{"role":"assistant","content":"部分正文"},"finish_reason":null}]}',
      'data: {"error":{"message":"Unavailable","type":"server_error"}}',
      'data: [DONE]',
    ].join('\n\n'), { headers: { 'content-type': 'text/event-stream' } }))
    const response = await chat()
    const stream = await response.text()
    expect(stream).toContain('部分正文')
    expect(stream).toContain('"type":"error"')
    expect(send).toHaveBeenCalledTimes(1)
  })
  it.each([401, 403])('does not retry a non-retryable upstream HTTP %i', async status => {
    send.mockImplementation(async () => Response.json({ error: { message: 'Rejected' } }, { status }))
    expect(await (await chat()).text()).toContain('"type":"error"')
    expect(send).toHaveBeenCalledTimes(1)
  })
  it('applies Gemini controls on the server without relying on the report client', async () => {
    read.mockResolvedValueOnce({ data: { ...settings, openai_model: 'gemini-3.8-flash', openai_base_url: 'https://generativelanguage.googleapis.com/v1beta/openai', custom_providers: null } })
    send.mockResolvedValueOnce(new Response('data: ok', { headers: { 'content-type': 'text/event-stream' } }))
    expect((await report('analysis', 'gemini-3.8-flash')).status).toBe(200)
    expect(JSON.parse(String(send.mock.calls[0]?.[1]?.body))).toMatchObject({ reasoning_effort: 'low', stream_options: { include_usage: true }, max_tokens: 300 })
  })
  it('gives a Gemini probe a bounded thinking budget and rejects empty success responses', async () => {
    const test = () => settingsRoutes.request('/test-model', {
      method: 'POST', headers, body: JSON.stringify({ provider: 'gemini', api_key: 'placeholder', model: 'gemini-3.1-pro-preview' }),
    }, env)
    send.mockResolvedValueOnce(Response.json({ choices: [{ message: { role: 'assistant', content: 'OK' }, finish_reason: 'stop', index: 0 }] }))
    expect(await (await test()).json()).toMatchObject({ ok: true, sample: 'OK' })
    expect(JSON.parse(String(send.mock.calls[0]?.[1]?.body))).toMatchObject({ reasoning_effort: 'low', max_tokens: 1024 })
    send.mockResolvedValueOnce(Response.json({ choices: [{ message: { role: 'assistant', content: '' }, finish_reason: 'length', index: 0 }] }))
    const empty = await test()
    expect(empty.status).toBe(422)
    expect(await empty.json()).toMatchObject({ ok: false, error: expect.stringContaining('没有正文') })
    expect(send).toHaveBeenCalledTimes(2)
  })
  it('keeps hosted checks restricted, accepts a personal public endpoint and rejects private URLs', async () => {
    const test = (base_url: string, personal = true) => settingsRoutes.request('/test-model', {
      method: 'POST', headers, body: JSON.stringify({ provider: 'openai', api_key: 'test', model: 'solo', base_url }),
    }, { ...env, MODEL_FETCH: personal ? send : undefined })
    expect((await test(endpoint, false)).status).toBe(400)
    expect((await test('https://127.0.0.1/v1')).status).toBe(400)
    expect(send).not.toHaveBeenCalled()
    send.mockResolvedValueOnce(Response.json({ choices: [{ message: { role: 'assistant', content: 'OK' }, finish_reason: 'stop', index: 0 }] }))
    const result = await test(endpoint)
    expect(await result.json()).toMatchObject({ ok: true, sample: 'OK' })
    expect(send.mock.calls[0]?.[0]).toBe(`${endpoint}/chat/completions`)
  })
})
