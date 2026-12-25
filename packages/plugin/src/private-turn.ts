import { readFileSync } from 'node:fs'
import { createConnection, isIPv4 } from 'node:net'
import type { RtcIceServer } from '@ds-harness-remote/webrtc'
import { z } from 'zod'

// Keep Relay in the request for gateways that require it. The order marks
// this dedicated attempt without changing the control protocol.
export function privateTurnPreferences(): ['relay', 'turn'] {
  return ['relay', 'turn']
}

const configSchema = z.object({
  peerDeviceId: z.string().min(1).max(256),
  url: z.string().max(128),
  username: z.string().min(1).max(256),
  credential: z.string().min(1).max(256),
}).strict()

interface PrivateTurn {
  peerDeviceId: string
  server: RtcIceServer
  host: string
  port: number
}

const configuredPrivateTurn = readPrivateTurn()

export function privateTurnForPeer(peerDeviceId: string): PrivateTurn | undefined {
  return configuredPrivateTurn?.peerDeviceId === peerDeviceId ? configuredPrivateTurn : undefined
}

function readPrivateTurn(): PrivateTurn | undefined {
  try {
    const path = new URL('./private-turn.json', import.meta.url)
    const config = configSchema.parse(JSON.parse(readFileSync(path, 'utf8')))
    const match = /^turn:([\d.]+):(\d{1,5})\?transport=tcp$/.exec(config.url)
    if (match === null) return undefined
    const host = match[1]!
    const port = Number(match[2])
    if (!isIPv4(host) || !isPrivateTurnAddress(host) || port < 1 || port > 65_535) return undefined
    return {
      peerDeviceId: config.peerDeviceId,
      host,
      port,
      server: { urls: config.url, username: config.username, credential: config.credential },
    }
  } catch {
    // The file is optional. An absent or invalid local route leaves the
    // standard transport sequence available.
    return undefined
  }
}

function isPrivateTurnAddress(host: string): boolean {
  const [a, b = 0] = host.split('.').map(Number)
  return host === '127.0.0.1' || a === 10 || (a === 172 && b >= 16 && b <= 31) || (a === 192 && b === 168)
}

export function privateTurnReachable({ host, port }: PrivateTurn, signal?: AbortSignal): Promise<boolean> {
  if (signal?.aborted) return Promise.resolve(false)
  return new Promise(resolve => {
    const socket = createConnection({ host, port, timeout: 500 })
    const abort = () => finish(false)
    const finish = (reachable: boolean) => {
      signal?.removeEventListener('abort', abort)
      socket.destroy()
      resolve(reachable)
    }
    socket.once('connect', () => finish(true))
    socket.once('error', () => finish(false))
    socket.once('timeout', () => finish(false))
    signal?.addEventListener('abort', abort, { once: true })
  })
}
