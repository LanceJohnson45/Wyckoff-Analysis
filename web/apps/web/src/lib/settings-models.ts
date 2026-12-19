import {
  MODEL_SCENES, PROVIDER_BASE_URLS, PROVIDER_DEFAULT_MODELS, isPublicModelUrl,
  type ModelScene, type Provider, type SceneModels,
} from '@wyckoff/shared'

export interface ProviderConfig {
  api_key: string
  model: string
  base_url: string
}

export interface ModelDraft {
  chatProvider: Provider
  configs: Record<string, ProviderConfig>
  scenes: SceneModels
}

export function effectiveModel(draft: ModelDraft, scene: ModelScene) {
  const override = draft.scenes[scene]
  const provider = override?.provider ?? draft.chatProvider
  const config = draft.configs[provider] ?? { api_key: '', model: '', base_url: '' }
  return {
    provider,
    api_key: config.api_key.trim(),
    model: override?.model.trim() || config.model.trim() || PROVIDER_DEFAULT_MODELS[provider],
    base_url: config.base_url.trim() || PROVIDER_BASE_URLS[provider],
  }
}

export const OPEN_CODE_GO_URL = 'https://opencode.ai/inference/go/openai/v1'

export function openCodePlan(url: string) {
  const base = url.trim().replace(/\/+$/, '')
  if (base === OPEN_CODE_GO_URL) return 'go'
  if (base === 'https://opencode.ai/inference/openai/v1') return 'payg'
}

export function invalidModelUrl(url: string) {
  return Boolean(url.trim()) && !isPublicModelUrl(url.trim())
}

export function sameScenes(left: SceneModels, right: SceneModels) {
  return MODEL_SCENES.every((id) => left[id]?.provider === right[id]?.provider
    && left[id]?.model.trim() === right[id]?.model.trim())
}

function objectFields(value: unknown): Record<string, unknown> {
  return value && typeof value === 'object' && !Array.isArray(value) ? { ...value } : {}
}

export function parseCustomProviders(raw: unknown) {
  try {
    return objectFields(typeof raw === 'string' ? JSON.parse(raw) : raw)
  } catch {
    return {}
  }
}

export function buildCustomProviders(raw: unknown, oneRoute: ProviderConfig | undefined, scenes?: SceneModels) {
  const custom = parseCustomProviders(raw)
  if (oneRoute) {
    const previous = objectFields(custom['1route'])
    const baseurl = oneRoute.base_url || PROVIDER_BASE_URLS['1route']
    custom['1route'] = {
      ...previous,
      apikey: oneRoute.api_key,
      model: oneRoute.model || PROVIDER_DEFAULT_MODELS['1route'],
      baseurl,
      ...('api_key' in previous && { api_key: oneRoute.api_key }),
      ...('base_url' in previous && { base_url: baseurl }),
    }
  }
  if (scenes) {
    const next = objectFields(custom.__scenes)
    for (const id of MODEL_SCENES) {
      const entry = scenes[id]
      if (entry) next[id] = { provider: entry.provider, model: entry.model.trim() }
      else delete next[id]
    }
    if (Object.keys(next).length) custom.__scenes = next
    else delete custom.__scenes
  }
  return custom
}
