import { PROVIDERS, type Provider } from './constants'

export const MODEL_SCENES = ['chat', 'analysis', 'battle', 'portfolio'] as const
export type ModelScene = typeof MODEL_SCENES[number]
export type SceneModels = Partial<Record<ModelScene, { provider: Provider; model: string }>>

export function readSceneModels(customProviders: unknown): SceneModels {
  const result: SceneModels = {}
  let raw = customProviders
  if (typeof raw === 'string') {
    try { raw = JSON.parse(raw) } catch { return result }
  }
  if (!raw || typeof raw !== 'object' || !('__scenes' in raw)) return result
  const scenes = raw.__scenes as Record<string, unknown> | null
  for (const scene of MODEL_SCENES) {
    const entry = scenes?.[scene]
    if (!entry || typeof entry !== 'object' || !('provider' in entry)) continue
    const provider = PROVIDERS.find(id => id === entry.provider)
    if (!provider) continue
    const model = 'model' in entry && typeof entry.model === 'string' ? entry.model.trim() : ''
    result[scene] = { provider, model }
  }
  return result
}

// The Node transport also checks the actual peer address before connecting.
export function isPublicModelUrl(raw: string): boolean {
  try {
    if (!/^https:\/\//i.test(raw) || /[\s\\?#]/.test(raw)) return false
    const url = new URL(raw)
    if (url.protocol !== 'https:' || url.username || url.password || url.port) return false
    const host = url.hostname
    return host.length <= 253 && host.includes('.') && !/(^|\.)(localhost|local|internal|lan|home|arpa|\d+)$/.test(host)
      && host.split('.').every(part => /^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/.test(part))
  } catch {
    return false
  }
}
