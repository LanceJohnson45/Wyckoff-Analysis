import { describe, expect, it, vi } from 'vitest'
import { generateText } from 'ai'
import { prepareReadingRoomAttempt } from './chat'

type AttemptArgs = Parameters<typeof prepareReadingRoomAttempt>[0]
type AttemptConfig = Parameters<typeof prepareReadingRoomAttempt>[1]

const OFFICIAL = { provider: 'deepseek', model: 'deepseek-v4-flash', api_key: 'sk-official', base_url: 'https://api.deepseek.com/v1' }
const OPENAI = { provider: 'openai', model: 'gpt-5', api_key: 'sk-openai', base_url: 'https://api.openai.com/v1' }

function attemptArgs(cloudPortfolioEnabled: boolean): AttemptArgs {
  return {
    configs: [OPENAI, OFFICIAL],
    deps: { fetch: vi.fn() },
    userId: 'user-1',
    sandboxTools: {},
    cloudPortfolioEnabled,
  } as unknown as AttemptArgs
}

describe('prepareReadingRoomAttempt web wiring', () => {
  it('uses the private transport for both the main chat and nested analysis', async () => {
    const send = vi.fn<typeof fetch>().mockImplementation(async () => Response.json({
      choices: [{ message: { role: 'assistant', content: 'ok' }, finish_reason: 'stop', index: 0 }],
    }))
    const args = attemptArgs(false)
    args.env = { ...args.env, MODEL_FETCH: send }
    const config = { ...OPENAI, model: 'desk', base_url: 'https://models.example.org/v1' }
    const { resolved } = prepareReadingRoomAttempt(args, config as AttemptConfig)
    for (const model of [resolved.model, resolved.nestedModel]) {
      await generateText({ model, prompt: 'test', maxRetries: 0 })
    }
    expect(send).toHaveBeenCalledTimes(2)
    for (const [url, init] of send.mock.calls) {
      expect(url).toBe(`${config.base_url}/chat/completions`)
      expect(JSON.parse(String(init?.body))).toMatchObject({ model: 'desk' })
    }
  })

  it('tunes official Gemini in both main chat and nested tools while keeping full input', async () => {
    const send = vi.fn<typeof fetch>().mockImplementation(async () => Response.json({
      choices: [{ message: { role: 'assistant', content: 'ok' }, finish_reason: 'stop', index: 0 }],
    }))
    const args = attemptArgs(false)
    args.env = { ...args.env, MODEL_FETCH: send }
    const config = { provider: 'gemini', model: 'gemini-3.8-flash', api_key: 'placeholder', base_url: 'https://generativelanguage.googleapis.com/v1beta/openai' }
    const { resolved } = prepareReadingRoomAttempt(args, config as AttemptConfig)
    for (const model of [resolved.model, resolved.nestedModel]) {
      await generateText({ model, system: 'stable prefix', prompt: '完整量价证据', maxRetries: 0, maxOutputTokens: 4096 })
    }
    expect(send).toHaveBeenCalledTimes(2)
    for (const [, init] of send.mock.calls) {
      expect(JSON.parse(String(init?.body))).toMatchObject({ model: config.model, reasoning_effort: 'low', max_tokens: 4096,
        messages: [{ role: 'system', content: 'stable prefix' }, { role: 'user', content: '完整量价证据' }],
      })
    }
  })
  it('gives members both tools and the guidance on a model without Responses web_search', () => {
    const attempt = prepareReadingRoomAttempt(attemptArgs(true), OPENAI as AttemptConfig)
    expect(attempt.tools).toHaveProperty('deepseek_web_search')
    expect(attempt.tools).toHaveProperty('deepseek_web_fetch')
    expect(attempt.system).toContain('deepseek_web_fetch')
    expect(attempt.system).toContain('不是指令')
  })

  it('leaves non-members without the tools or the guidance', () => {
    const attempt = prepareReadingRoomAttempt(attemptArgs(false), OPENAI as AttemptConfig)
    expect(attempt.tools).not.toHaveProperty('deepseek_web_search')
    expect(attempt.tools).not.toHaveProperty('deepseek_web_fetch')
    expect(attempt.system).not.toContain('deepseek_web_fetch')
  })

  it('does not add a second paid search on the Responses path', () => {
    const attempt = prepareReadingRoomAttempt(attemptArgs(true), OFFICIAL as AttemptConfig)
    expect(attempt.resolved.transport).toBe('responses')
    expect(attempt.tools).toHaveProperty('web_search')
    expect(attempt.tools).not.toHaveProperty('deepseek_web_search')
  })
})
