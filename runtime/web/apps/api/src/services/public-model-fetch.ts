import { lookup, type LookupAddress } from 'node:dns'
import type { ClientRequest, IncomingMessage } from 'node:http'
import { request } from 'node:https'
import { BlockList, isIP } from 'node:net'
import { Readable } from 'node:stream'
import { isPublicModelUrl } from '@wyckoff/shared'

const TIMEOUT_MS = 120_000
const reserved = new BlockList()
for (const [network, bits] of [
  ['0.0.0.0', 8], ['10.0.0.0', 8], ['100.64.0.0', 10], ['127.0.0.0', 8],
  ['169.254.0.0', 16], ['172.16.0.0', 12], ['192.0.0.0', 24], ['192.0.2.0', 24],
  ['192.88.99.0', 24], ['192.168.0.0', 16], ['198.18.0.0', 15], ['198.51.100.0', 24],
  ['203.0.113.0', 24], ['224.0.0.0', 3], ['168.63.129.16', 32], // Azure platform VIP
] as const) reserved.addSubnet(network, bits)

const globalV6 = new BlockList()
globalV6.addSubnet('2000::', 3, 'ipv6')
for (const [network, bits] of [
  ['2001::', 23], ['2001:db8::', 32], ['2002::', 16], ['3ffe::', 16], ['3fff::', 20],
] as const) reserved.addSubnet(network, bits, 'ipv6')

function isPublic({ address, family }: LookupAddress): boolean {
  if (address.includes('%') || isIP(address) !== family) return false
  if (family === 4) return !reserved.check(address)
  return family === 6 && globalV6.check(address, 'ipv6') && !reserved.check(address, 'ipv6')
}

function modelResponse(message: IncomingMessage): Response {
  const status = message.statusCode ?? 0
  if (status < 200 || status > 599 || (status >= 300 && status < 400)) {
    throw new Error('Invalid model response')
  }
  const headers = new Headers()
  for (const [name, value] of Object.entries(message.headers)) {
    if (typeof value === 'string') headers.set(name, value)
    else value?.forEach(item => headers.append(name, item))
  }
  if (status === 204 || status === 205) {
    message.resume()
    return new Response(null, { status, headers })
  }
  // The API project declares Workers streams globally, but Node supplies both Web APIs here.
  const body = Readable.toWeb(message) as unknown as ReadableStream<Uint8Array>
  return new Response(body, { status, headers })
}

function modelHeaders(hostname: string, body: string, init?: HeadersInit) {
  try {
    const headers = new Headers(init)
    headers.set('host', hostname)
    headers.set('accept-encoding', 'identity')
    headers.set('content-length', String(Buffer.byteLength(body)))
    headers.delete('transfer-encoding')
    return Object.fromEntries(headers)
  } catch {
    throw new TypeError('Invalid model request headers')
  }
}

export const publicModelFetch: typeof globalThis.fetch = async (input, init) => {
  const raw = typeof input === 'string' ? input : input instanceof URL ? input.href : input.url
  if (!isPublicModelUrl(raw)) throw new TypeError('Invalid model URL')
  const { hostname, pathname } = new URL(raw)
  const source = input instanceof Request ? input : undefined
  const signal = init?.signal ?? source?.signal
  const body = init?.body
  if ((init?.method ?? source?.method)?.toUpperCase() !== 'POST' || typeof body !== 'string') {
    throw new TypeError('Expected a model POST with a string body')
  }
  const headers = modelHeaders(hostname, body, init?.headers ?? source?.headers)
  return new Promise<Response>((resolve, reject) => {
    let outgoing: ClientRequest | undefined
    let incoming: IncomingMessage | undefined
    let stopped = false
    const cleanup = () => {
      stopped = true
      clearTimeout(timer)
      signal?.removeEventListener('abort', abort)
    }
    const fail = (error = new TypeError('Model request failed')) => {
      if (stopped) return
      cleanup()
      incoming?.destroy(error)
      outgoing?.destroy()
      reject(error)
    }
    const abort = () => fail(new DOMException('Model request aborted', 'AbortError'))
    const timeout = () => fail(new DOMException('Model request timed out', 'TimeoutError'))
    const timer = setTimeout(timeout, TIMEOUT_MS)
    if (signal?.aborted) return abort()
    signal?.addEventListener('abort', abort, { once: true })
    lookup(hostname, { all: true }, (error, records) => {
      if (stopped) return
      if (error || !records.length || !records.every(isPublic)) return fail()
      try {
        outgoing = request({
          hostname: records[0].address, servername: hostname, port: 443, agent: false,
          rejectUnauthorized: true, method: 'POST', path: pathname, headers,
        }, message => {
          if (stopped) return message.destroy()
          incoming = message
          clearTimeout(timer)
          message.once('close', cleanup)
          message.on('error', () => fail())
          try {
            resolve(modelResponse(message))
          } catch {
            fail()
          }
        })
        outgoing.on('error', () => fail())
        outgoing.setTimeout(TIMEOUT_MS, timeout)
        outgoing.end(body)
      } catch {
        fail()
      }
    })
  })
}
