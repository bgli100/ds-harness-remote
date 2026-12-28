import type { RemoteClientCore } from '@ds-harness-remote/client-core'
import { reconnectDelay } from './reconnect-delay.js'
import type { ResolvedConfig } from './config.js'

/** Retry only carrier establishment, never an RPC or an outgoing user action. */
export class ClientReconnect {
  private pending?: AbortController

  constructor(private readonly config: ResolvedConfig['reconnect']) {}

  cancel(): void {
    this.pending?.abort()
    this.pending = undefined
  }

  start(connect: (signal: AbortSignal) => Promise<void>, error?: Error, preferPrivateTurn = false): void {
    this.cancel()
    // A gateway can mark the old connection ID as permanently gone. That
    // verdict ends the old carrier and still permits a fresh authenticated dial.
    const retired = error !== undefined && 'code' in error && error.code === 'CONNECTION_NOT_FOUND'
    if (!this.config.enabled || (!retired && !canReconnect(error))) return
    const pending = new AbortController()
    this.pending = pending
    void this.run(connect, pending, preferPrivateTurn).finally(() => {
      if (this.pending === pending) this.pending = undefined
    })
  }

  private async run(connect: (signal: AbortSignal) => Promise<void>, pending: AbortController, preferPrivateTurn: boolean): Promise<void> {
    let attempt = 0
    while (!pending.signal.aborted) {
      const delay = preferPrivateTurn
        ? Math.random() * (attempt === 0 ? Math.min(1_000, this.config.maxDelayMs) : this.config.maxDelayMs)
        : reconnectDelay(this.config, attempt)
      attempt = Math.min(attempt + 1, 30)
      await new Promise<void>(resolve => {
        const finish = () => {
          clearTimeout(timer)
          pending.signal.removeEventListener('abort', finish)
          resolve()
        }
        const timer = setTimeout(finish, delay)
        pending.signal.addEventListener('abort', finish, { once: true })
      })
      if (pending.signal.aborted) return
      try {
        await connect(pending.signal)
        return
      } catch (error) {
        if (!canReconnect(error)) return
      }
    }
  }
}

function canReconnect(error: unknown): boolean {
  if (typeof error !== 'object' || error === null) return true
  const failure = error as { code?: unknown; retryable?: unknown }
  // Explicit protocol/authentication failures fail closed, including 4003.
  // Unknown network exceptions (e.g. fetch TypeError) can recover.
  if (failure.code !== undefined && ![
    'HOST_OFFLINE', 'CONNECTION_FAILED', 'CONNECTION_NOT_FOUND', 'RPC_TIMEOUT',
    // A failed dial clears the cached gateway. Retry discovery on the next backoff.
    'TRANSPORT_SETUP_FAILED', 'TRANSPORT_CLOSED',
    'P2P_FAILED', 'TURN_UNAVAILABLE', 'RELAY_UNAVAILABLE', 'RATE_LIMITED', 'SLOW_CONSUMER', 'INTERNAL_ERROR',
  ].includes(String(failure.code))) return false
  return failure.retryable !== false
}

/** A connected socket or ICE state can outlive the authenticated data path. */
export function monitorPeerChannel(
  client: Pick<RemoteClientCore, 'rpc' | 'onClose'>,
  onUnresponsive: () => void,
  { intervalMs, timeoutMs } = { intervalMs: 10_000, timeoutMs: 5_000 },
): void {
  const lifetime = new AbortController()
  let timer: ReturnType<typeof setTimeout>
  let misses = 0
  const stop = () => {
    clearTimeout(timer)
    lifetime.abort()
    unsubscribe()
  }
  const unsubscribe = client.onClose(stop)

  async function probe(): Promise<void> {
    try {
      await client.rpc('harness.transport.describe', {}, lifetime.signal, { timeoutMs })
      misses = 0
    } catch (error) {
      if (lifetime.signal.aborted) return
      // A Host error response still proves that the data channel delivered a reply.
      if (error instanceof Error && 'code' in error && error.code === 'RPC_TIMEOUT') misses += 1
      else misses = 0
    }
    if (lifetime.signal.aborted) return
    if (misses >= 2) {
      stop()
      onUnresponsive()
      return
    }
    schedule()
  }

  function schedule(): void {
    timer = setTimeout(() => { void probe() }, intervalMs)
    timer.unref()
  }

  schedule()
}
