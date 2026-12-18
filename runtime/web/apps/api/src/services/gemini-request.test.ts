import { describe, expect, it } from 'vitest'
import { isGoogleGeminiChat, patchGeminiRequestBody } from '@wyckoff/shared'

const endpoint = 'https://generativelanguage.googleapis.com/v1beta/openai/chat/completions'
const patch = (body: object, url = endpoint, purpose: 'analysis' | 'probe' = 'analysis') => JSON.parse(String(patchGeminiRequestBody(url, JSON.stringify(body), purpose)))

describe('Gemini request cost controls', () => {
  it.each(['gemini-2.5-flash', 'gemini-3.8-flash', 'models/gemini-3-flash-preview'])(
    'uses low thinking for %s without changing evidence, signatures or output limits', model => {
      const messages = [{ role: 'assistant', tool_calls: [{ id: 'tool', extra_content: { google: { thought_signature: 'opaque' } } }] }]
      expect(patch({ model, messages, max_tokens: 8192, stream: true })).toEqual({
        model, messages, max_tokens: 8192, stream: true, reasoning_effort: 'low', stream_options: { include_usage: true },
      })
    },
  )
  it.each(['gemini-2.0-flash', 'gemini-2.5-flash-lite', 'gemini-3.1-flash-lite', 'gemini-3.5-flash-lite', 'gemini-3.1-pro-preview', 'gemini-4-neon', 'unknown', 'not-gemini-3.8-flash'])(
    'keeps analysis thinking defaults for %s', model => {
      expect(patch({ model })).toEqual({ model })
    },
  )
  it('respects explicit effort and native Google thinking configurations', () => {
    expect(patch({ model: 'gemini-3.8-flash', reasoning_effort: 'high' }).reasoning_effort).toBe('high')
    const original = { model: 'gemini-3.8-flash', extra_body: { google: { thinking_config: { thinking_level: 'high' } } } }
    expect(patch(original)).toEqual(original)
    expect(patch({ model: 'gemini-3.1-pro-preview' }, endpoint, 'probe').reasoning_effort).toBe('low')
    expect(patch({ model: 'gemini-2.5-flash-lite' }, endpoint, 'probe')).toEqual({ model: 'gemini-2.5-flash-lite' })
    expect(patch({ model: 'gemini-3.1-flash-lite' }, endpoint, 'probe')).toEqual({ model: 'gemini-3.1-flash-lite' })
  })
  it.each([
    'https://opencode.ai/inference/go/openai/v1/chat/completions',
    'https://models.example.org/v1/chat/completions',
    'https://generativelanguage.googleapis.com.attacker.org/v1beta/openai/chat/completions',
    'https://generativelanguage.googleapis.com/v1beta/models/gemini-3.8-flash:generateContent',
  ])('does not inject Google options into %s', url => {
    expect(isGoogleGeminiChat(url)).toBe(false)
    const body = JSON.stringify({ model: 'gemini-3.8-flash', stream: true })
    expect(patchGeminiRequestBody(url, body)).toBe(body)
  })
  it('handles malformed bodies and is idempotent with stable message bytes', () => {
    expect(patchGeminiRequestBody(endpoint, '{')).toBe('{')
    expect(patchGeminiRequestBody(endpoint, null)).toBeNull()
    const raw = JSON.stringify({ model: 'gemini-3.8-flash', messages: [{ role: 'system', content: 'stable\n前缀' }], stream: true })
    const once = patchGeminiRequestBody(endpoint, raw)
    expect(patchGeminiRequestBody(endpoint, once)).toBe(once)
  })
})
