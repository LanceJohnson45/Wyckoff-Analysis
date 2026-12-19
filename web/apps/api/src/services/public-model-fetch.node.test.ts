import type { LookupAddress } from 'node:dns'
import type { RequestOptions } from 'node:https'
import type { PassThrough } from 'node:stream'
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest'

const endpoint = 'https://models.example.com/v1/chat/completions'
const post = { method: 'POST', body: JSON.stringify({ model: '模型' }) }
const ipv4 = { address: '8.8.8.8', family: 4 }
const ipv6 = { address: '2606:4700:4700::1111', family: 6 }
const lookup = vi.fn()
const request = vi.fn()

// The Workers suite collects *.test.ts too. Keep Node builtins out of its module graph.
describe.skipIf('WebSocketPair' in globalThis)('publicModelFetch', () => {
  let fetchModel: typeof globalThis.fetch
  let reply: PassThrough & { statusCode: number; headers: Record<string, string> }
  let outgoing: PassThrough & { setTimeout: ReturnType<typeof vi.fn> }

  beforeAll(async () => {
    vi.doMock('node:dns', () => ({ lookup }))
    vi.doMock('node:https', () => ({ request }))
    fetchModel = (await import('./public-model-fetch')).publicModelFetch
  })

  beforeEach(async () => {
    const { PassThrough } = await import('node:stream')
    outgoing = Object.assign(new PassThrough(), { setTimeout: vi.fn() })
    reply = Object.assign(new PassThrough(), {
      statusCode: 200, headers: { 'content-type': 'application/json' },
    })
    lookup.mockReset().mockImplementation((_host, _options, done) => done(null, [ipv4]))
    request.mockReset().mockImplementation((_options: RequestOptions, receive) => {
      queueMicrotask(() => receive(reply))
      return outgoing
    })
  })

  afterEach(() => {
    vi.useRealTimers()
    outgoing.destroy()
    reply.destroy()
  })

  it.each([
    'http://models.example.com', 'https://models.example.com:8443', 'https://localhost',
    'https://8.8.8.8', 'https://[::1]', 'https://user:pass@models.example.com',
    `${endpoint}?key=secret`, `${endpoint}#secret`,
  ])('rejects %s before DNS', async url => {
    await expect(fetchModel(url, post)).rejects.toThrow(/^Invalid model URL$/)
    expect(lookup).not.toHaveBeenCalled()
    expect(request).not.toHaveBeenCalled()
  })

  it.each([
    '0.0.0.0', '127.0.0.1', '10.1.1.1', '100.64.1.1', '169.254.169.254', '172.31.1.2',
    '192.168.1.1', '198.18.0.1', '192.0.2.1', '203.0.113.1', '224.0.0.1', '255.255.255.255',
    '::1', '::ffff:127.0.0.1', 'fc00::1', 'fe80::1', '64:ff9b::a00:1', '2001:db8::1',
    '2002:7f00:1::', '3fff::1', 'ff02::1', 'invalid',
  ])('rejects mixed DNS answers containing %s', async address => {
    lookup.mockImplementationOnce((_host, _options, done) => {
      done(null, [ipv4, { address, family: address.includes(':') ? 6 : 4 }])
    })
    await expect(fetchModel(endpoint, post)).rejects.toThrow('Model request failed')
    expect(request).not.toHaveBeenCalled()
  })

  it.each([ipv4, ipv6])('pins $address and retains the TLS and HTTP hostname', async record => {
    lookup.mockImplementationOnce((_host, _options, done) => done(null, [record]))
    const response = await fetchModel(new URL(endpoint), {
      ...post, headers: { host: 'wrong.example.com', authorization: 'Bearer test', 'content-length': '1' },
    })
    expect(lookup).toHaveBeenCalledExactlyOnceWith('models.example.com', { all: true }, expect.any(Function))
    expect(request.mock.calls[0][0]).toMatchObject({
      hostname: record.address, port: 443, servername: 'models.example.com', rejectUnauthorized: true,
      agent: false, method: 'POST', path: '/v1/chat/completions',
      headers: { host: 'models.example.com', authorization: 'Bearer test', 'content-length': String(Buffer.byteLength(post.body)) },
    })
    expect(outgoing.read().toString()).toBe(post.body)
    reply.end('{"ok":true}')
    await expect(response.json()).resolves.toEqual({ ok: true })
  })

  it('refuses redirects without a second request', async () => {
    reply.statusCode = 307
    reply.headers.location = 'https://other.example.com/'
    await expect(fetchModel(endpoint, post)).rejects.toThrow('Model request failed')
    expect(request).toHaveBeenCalledTimes(1)
    expect(reply.destroyed).toBe(true)
  })

  it('streams SSE before completion and aborts the pending read', async () => {
    const controller = new AbortController()
    reply.headers['content-type'] = 'text/event-stream'
    const response = await fetchModel(endpoint, { ...post, signal: controller.signal })
    expect(response.headers.get('content-type')).toBe('text/event-stream')
    const reader = response.body!.getReader()
    reply.write('data: first\n\n')
    expect(new TextDecoder().decode((await reader.read()).value)).toBe('data: first\n\n')
    const pending = reader.read()
    controller.abort()
    await expect(pending).rejects.toMatchObject({ name: 'AbortError' })
    expect(outgoing.destroyed).toBe(true)
  })

  it.each(['abort', 'timeout'])('ignores late DNS results after %s', async kind => {
    vi.useFakeTimers()
    const controller = new AbortController()
    let answer!: (error: null, records: LookupAddress[]) => void
    lookup.mockImplementationOnce((_host, _options, done) => { answer = done })
    const pending = fetchModel(endpoint, { ...post, signal: controller.signal })
    if (kind === 'abort') controller.abort()
    else vi.runAllTimers()
    await expect(pending).rejects.toMatchObject({ name: kind === 'abort' ? 'AbortError' : 'TimeoutError' })
    answer(null, [ipv4])
    expect(request).not.toHaveBeenCalled()
  })

  it('destroys a pending request when aborted before response headers', async () => {
    const controller = new AbortController()
    request.mockReturnValueOnce(outgoing)
    const pending = fetchModel(endpoint, { ...post, signal: controller.signal })
    controller.abort()
    await expect(pending).rejects.toMatchObject({ name: 'AbortError' })
    expect(outgoing.destroyed).toBe(true)
  })

  it('terminates an idle response stream on socket timeout', async () => {
    const response = await fetchModel(endpoint, post)
    const pending = response.text()
    const [milliseconds, timeout] = outgoing.setTimeout.mock.calls[0]
    expect(milliseconds).toBeGreaterThan(0)
    timeout()
    await expect(pending).rejects.toMatchObject({ name: 'TimeoutError' })
    expect(reply.destroyed).toBe(true)
  })

  it('does not expose transport errors', async () => {
    request.mockImplementationOnce(() => { throw new Error('Bearer secret') })
    await expect(fetchModel(endpoint, post)).rejects.toThrow(/^Model request failed$/)
  })
})
