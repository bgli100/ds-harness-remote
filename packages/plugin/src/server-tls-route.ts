import { readFileSync } from 'node:fs'
import { Agent, request } from 'node:https'
import { isIPv4 } from 'node:net'
import { Readable } from 'node:stream'
import { connect as connectTls } from 'node:tls'
import { z } from 'zod'

const localRouteSchema = z.object({
  origin: z.string().url(),
  address: z.string(),
  port: z.number().int().min(1).max(65_535),
}).strict()

function isLocalRouteAddress(address: string): boolean {
  if (!isIPv4(address)) return false
  const [first, second = 0] = address.split('.').map(Number)
  return first === 127 || first === 10 || (first === 172 && second >= 16 && second <= 31)
    || (first === 192 && second === 168)
}

/** A socket route retains the original HTTPS identity for SNI and certificate checks. */
export function createServerRouteAgent(origin: URL, address: string, port: number): Agent {
  const agent = new Agent({ keepAlive: true })
  agent.createConnection = () => connectTls({
    host: address,
    port,
    servername: origin.hostname,
  })
  return agent
}

function readLocalRoute(): { host: string; agent: Agent } | undefined {
  try {
    const file = new URL('./server-route.json', import.meta.url)
    const route = localRouteSchema.parse(JSON.parse(readFileSync(file, 'utf8')))
    const url = new URL(route.origin)
    if (url.protocol !== 'https:' || url.origin !== route.origin || !isLocalRouteAddress(route.address)) return undefined
    return { host: url.host, agent: createServerRouteAgent(url, route.address, route.port) }
  } catch {
    return undefined
  }
}

const route = readLocalRoute()

export function serverRouteAgent(url: URL): Agent | undefined {
  if (url.protocol !== 'https:' && url.protocol !== 'wss:') return undefined
  return route?.host === url.host ? route.agent : undefined
}

/** Control API requests are JSON and must stay with the original Server origin. */
export function requestServerOverRoute(url: URL, init: RequestInit, agent: Agent): Promise<Response> {
  const body = init.body
  if (body !== undefined && body !== null && typeof body !== 'string') {
    return Promise.reject(new TypeError('The routed Server request requires a JSON body.'))
  }
  const headers = new Headers(init.headers)
  headers.set('accept-encoding', 'identity')
  if (typeof body === 'string') headers.set('content-length', String(Buffer.byteLength(body)))
  const outgoingHeaders: Record<string, string> = Object.create(null)
  headers.forEach((value, name) => { outgoingHeaders[name] = value })
  return new Promise((resolve, reject) => {
    const outgoing = request(url, {
      agent,
      method: init.method,
      signal: init.signal ?? undefined,
      headers: outgoingHeaders,
    }, incoming => {
      const status = incoming.statusCode ?? 502
      if (status >= 300 && status < 400) {
        incoming.resume()
        reject(new Error('The configured Server returned a redirect.'))
        return
      }
      const responseHeaders = new Headers()
      for (const [name, value] of Object.entries(incoming.headers)) {
        if (value !== undefined) responseHeaders.set(name, Array.isArray(value) ? value.join(', ') : value)
      }
      const hasBody = status !== 204 && status !== 205 && init.method !== 'HEAD'
      if (!hasBody) incoming.resume()
      const stream = hasBody ? Readable.toWeb(incoming) as ReadableStream<Uint8Array> : null
      resolve(new Response(stream, { status, headers: responseHeaders }))
    })
    outgoing.once('error', reject)
    outgoing.end(body ?? undefined)
  })
}
