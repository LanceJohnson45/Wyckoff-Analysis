export function isGoogleGeminiChat(url: string): boolean {
  try {
    const target = new URL(url)
    return target.origin === 'https://generativelanguage.googleapis.com'
      && /^\/v1(?:beta)?\/openai\/chat\/completions$/.test(target.pathname)
  } catch {
    return false
  }
}

export function patchGeminiRequestBody(
  url: string,
  body: BodyInit | null | undefined,
  purpose: 'analysis' | 'probe' = 'analysis',
): BodyInit | null | undefined {
  if (!isGoogleGeminiChat(url) || typeof body !== 'string') return body
  try {
    const payload = JSON.parse(body)
    if (!payload || typeof payload !== 'object' || Array.isArray(payload)) return body
    const model = String(payload.model || '').replace(/^models\//, '')
    const thinking = /^gemini-(?:2\.5(?:-|$)|[34](?:\.|-))/.test(model)
    const lightweight = /(?:^|-)flash(?:-|$)/.test(model)
    // Pro keeps its reasoning default; explicit caller budgets always win.
    if (thinking && (purpose === 'probe' || lightweight) && payload.reasoning_effort == null
      && payload.extra_body?.google?.thinking_config == null) {
      payload.reasoning_effort = 'low'
    }
    if (payload.stream === true) {
      payload.stream_options = { ...payload.stream_options, include_usage: true }
    }
    return JSON.stringify(payload)
  } catch {
    return body
  }
}
