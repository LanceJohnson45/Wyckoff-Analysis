import { Hono } from 'hono'
import { z } from 'zod'
import { DEEPSEEK_AGENT_MAX_OUTPUT_TOKENS, patchGeminiRequestBody } from '@wyckoff/shared'
import type { Env } from '../app'
import { authMiddleware, createUserSupabase, type AuthContext } from '../middleware/auth'
import { anthropicBaseUrl, modelSessionFetch } from '../services/chat-language-model'
import { loadLLMConfigs } from './chat'

const reportScene = z.enum(['analysis', 'battle', 'portfolio'])
const reportBody = z.object({
  model: z.string().min(1),
  messages: z.array(z.object({ role: z.enum(['system', 'assistant', 'user']), content: z.string() })).min(1),
  system: z.string().optional(),
  temperature: z.number().min(0).max(2).optional(),
  max_tokens: z.number().int().positive().max(DEEPSEEK_AGENT_MAX_OUTPUT_TOKENS),
  thinking: z.object({ type: z.enum(['enabled', 'disabled']) }).optional(),
  reasoning_effort: z.enum(['low', 'high', 'max']).optional(),
})

export const reportRoutes = new Hono<{ Bindings: Env; Variables: { auth: AuthContext } }>()
reportRoutes.use('*', authMiddleware)
reportRoutes.post('/:scene', async c => {
  const send = c.env.MODEL_FETCH
  if (!send || !c.env.OWNER_USER_ID) return c.json({ error: '报告服务未启用' }, 503)
  const scene = reportScene.safeParse(c.req.param('scene'))
  const body = reportBody.safeParse(await c.req.json().catch(() => null))
  if (!scene.success || !body.success) return c.json({ error: '无效报告请求' }, 400)
  const { accessToken, userId } = c.get('auth')
  const [config] = await loadLLMConfigs(createUserSupabase(c.env, accessToken), userId, scene.data)
  if (!config) return c.json({ error: '请检查场景模型配置' }, 400)
  if (config.model !== body.data.model) return c.json({ error: '模型配置已变更，请重试' }, 409)

  const anthropic = config.protocol === 'anthropic'
  const base = config.base_url.replace(/\/+$/, '')
  const url = anthropic ? `${anthropicBaseUrl(base)}/messages` : `${base}/chat/completions`
  const headers = new Headers({ 'Content-Type': 'application/json', Accept: 'text/event-stream' })
  if (anthropic) {
    headers.set('x-api-key', config.api_key)
    headers.set('anthropic-version', '2023-06-01')
  } else headers.set('Authorization', `Bearer ${config.api_key}`)
  try {
    const request = modelSessionFetch(send, c.req.header('X-Report-ID'))
    const upstream = await request(url, {
      method: 'POST', headers, signal: c.req.raw.signal, redirect: 'error',
      body: patchGeminiRequestBody(url, JSON.stringify({ ...body.data, model: config.model, stream: true })),
    })
    if (!upstream.ok || !upstream.body || !upstream.headers.get('content-type')?.includes('text/event-stream')) {
      await upstream.body?.cancel()
      const status = upstream.status >= 400 ? upstream.status : 502
      return Response.json({ error: { message: `模型未返回有效数据流 (${status})` } }, { status })
    }
    return new Response(upstream.body, { headers: {
      'content-type': 'text/event-stream', 'cache-control': 'private, no-store', 'x-accel-buffering': 'no',
    } })
  } catch {
    return c.json({ error: { message: '连接模型失败，请检查公网 HTTPS 地址和服务状态 (502)' } }, 502)
  }
})
