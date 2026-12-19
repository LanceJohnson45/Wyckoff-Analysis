import { describe, expect, it } from 'vitest'
import { MODEL_SCENES, readSceneModels, type SceneModels } from '@wyckoff/shared'
import { buildCustomProviders, effectiveModel, invalidModelUrl, openCodePlan, sameScenes } from '../settings-models'

const route = { api_key: 'route-key', model: 'default', base_url: 'https://api.example.com/v1' }
const openai = { api_key: 'openai-key', model: 'shared', base_url: 'https://openai.example.com/v1' }
const configs = { '1route': route, openai }
const draft = { configs, chatProvider: '1route' as const, scenes: {} }

describe('个人站模型设置', () => {
  it.each(MODEL_SCENES)('%s 旧配置跟随全局，指定供应商后复用其凭据和模型', (scene) => {
    expect(effectiveModel(draft, scene)).toEqual({ provider: '1route', ...route })
    const scenes = { [scene]: { provider: 'openai', model: ' ' } }
    expect(effectiveModel({ ...draft, scenes }, scene)).toEqual({ provider: 'openai', ...openai })
  })

  it('同一供应商独立模型保存回填，保留扩展内容且不复制密钥', () => {
    const raw = { other: [1, { enabled: true }], '1route': { api_key: 'old', metadata: [2] }, __scenes: { future: {} } }
    const scenes: SceneModels = {
      analysis: { provider: 'openai', model: ' foo ' }, battle: { provider: 'openai', model: 'bar' },
    }
    const saved = buildCustomProviders(JSON.stringify(raw), route, scenes)
    expect(saved.other).toEqual(raw.other)
    expect(saved['1route']).toMatchObject({ apikey: route.api_key, api_key: route.api_key, metadata: [2] })
    expect(saved.__scenes).toEqual({ future: {}, analysis: { provider: 'openai', model: 'foo' }, battle: scenes.battle })
    const loaded = readSceneModels(saved)
    expect(sameScenes(scenes, loaded)).toBe(true)
    expect(effectiveModel({ ...draft, scenes: loaded }, 'analysis')).toEqual({ ...openai, provider: 'openai', model: 'foo' })
    expect(effectiveModel({ ...draft, scenes: loaded }, 'battle').model).toBe('bar')
    expect(sameScenes(loaded, { ...loaded, analysis: scenes.battle })).toBe(false)
    expect(sameScenes(loaded, {})).toBe(false)
    expect(buildCustomProviders(saved, route, {}).__scenes).toEqual({ future: {} })
    expect(buildCustomProviders(saved, route).__scenes).toEqual(saved.__scenes)
  })

  it('distinguishes official OpenCode plans without redirecting third-party providers', () => {
    expect(openCodePlan('https://opencode.ai/inference/openai/v1/')).toBe('payg')
    expect(openCodePlan('https://opencode.ai/inference/go/openai/v1')).toBe('go')
    expect(openCodePlan('https://opencode.ai.example.com/inference/openai/v1')).toBeUndefined()
    expect(openCodePlan('https://opencode.ai/inference/anthropic/v1')).toBeUndefined()
  })

  it('地址允许默认值和公网 HTTPS，拒绝本机、HTTP 和非 443 端口', () => {
    expect(invalidModelUrl('')).toBe(false)
    expect(invalidModelUrl(route.base_url)).toBe(false)
    for (const url of ['http://example.com', 'https://localhost', 'https://example.com:8443']) {
      expect(invalidModelUrl(url)).toBe(true)
    }
  })
})
