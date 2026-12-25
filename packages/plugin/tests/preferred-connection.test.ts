import { expect, it, vi } from 'vitest'
import { connectPreferredTransport, connectPrivateTurn } from '../src/preferred-connection.js'
import { monitorPeerChannel } from '../src/client-reconnect.js'
import type { RemoteClientCore } from '@ds-harness-remote/client-core'
import type { AdaptiveTransport, AdaptiveTransportOptions } from '@ds-harness-remote/webrtc'

it('reports a Remote data channel blackhole after two unanswered probes and stops probing on close', async () => {
  vi.useFakeTimers()
  try {
    const timeout = Object.assign(new Error('probe timed out'), { code: 'RPC_TIMEOUT' })
    const rpc = vi.fn<RemoteClientCore['rpc']>().mockRejectedValue(timeout)
    const unresponsive = vi.fn()
    const unsubscribe = vi.fn()
    let closed!: () => void
    const client = {
      rpc: rpc as RemoteClientCore['rpc'],
      onClose: (callback: () => void) => { closed = callback; return unsubscribe },
    }
    monitorPeerChannel(client, unresponsive)
    await vi.advanceTimersByTimeAsync(10_000)
    expect(unresponsive).not.toHaveBeenCalled()
    rpc.mockResolvedValueOnce({})
    await vi.advanceTimersByTimeAsync(20_000)
    expect(unresponsive).not.toHaveBeenCalled()
    await vi.advanceTimersByTimeAsync(10_000)
    expect(unresponsive).toHaveBeenCalledOnce()
    expect(rpc).toHaveBeenCalledTimes(4)
    expect(rpc).toHaveBeenCalledWith('harness.transport.describe', {}, expect.any(AbortSignal), { timeoutMs: 5000 })
    expect(unsubscribe).toHaveBeenCalledOnce()
    expect(vi.getTimerCount()).toBe(0)

    monitorPeerChannel(client, unresponsive)
    closed()
    await vi.advanceTimersByTimeAsync(20_000)
    expect(rpc).toHaveBeenCalledTimes(4)
    expect(vi.getTimerCount()).toBe(0)
  } finally {
    vi.useRealTimers()
  }
})

it('uses only a working private TURN path and releases it before falling back', async () => {
  vi.useFakeTimers()
  try {
    const close = vi.fn(async () => {})
    const getStats = vi.fn(() => ({ mode: 'TURN' }))
    const transport = { connect: async () => {}, close, getStats }
    const create = () => transport as unknown as AdaptiveTransport

    expect(await connectPrivateTurn(create)).toBe(transport)
    expect(close).not.toHaveBeenCalled()
    expect(vi.getTimerCount()).toBe(0)

    getStats.mockReturnValueOnce({ mode: 'Relay' })
    await expect(connectPrivateTurn(create)).resolves.toBeUndefined()
    expect(close).toHaveBeenCalledTimes(1)

    const hanging = (hooks: Partial<AdaptiveTransportOptions>) => ({
      ...transport,
      connect: () => new Promise((_, reject) => {
        hooks.signal!.addEventListener('abort', () => reject(new Error('aborted')), { once: true })
      }),
    }) as unknown as AdaptiveTransport
    const timedOut = connectPrivateTurn(hanging)
    await vi.advanceTimersByTimeAsync(4_500)
    await expect(timedOut).resolves.toBeUndefined()
    expect(close).toHaveBeenCalledTimes(2)

    const denied = Object.assign(new Error('membership denied'), { code: 'MEMBERSHIP_REQUIRED' })
    await expect(connectPrivateTurn(() => ({
      ...transport, connect: async () => { throw denied },
    }) as unknown as AdaptiveTransport)).rejects.toBe(denied)
    expect(close).toHaveBeenCalledTimes(3)
  } finally {
    vi.useRealTimers()
  }
})

it('selects compatible independent connections with bounded waits and cleans up every loser', async () => {
  for (const scenario of ['direct-first', 'turn-first', 'turn-window', 'both-failed', 'legacy', 'cancel', 'auth-error', 'deadline', 'standby-closed', 'standby-timeout', 'standby-redirect', 'long-config'] as const) {
    vi.useFakeTimers()
    const abort = new AbortController()
    const legs = new Map<string, any>()
    const create = vi.fn((attempt: string, hooks: Partial<AdaptiveTransportOptions>) => {
      let resolve!: () => void, reject!: (error: Error) => void
      const ready = new Promise<void>((yes, no) => { resolve = yes; reject = no })
      const handlers = new Set<(error?: Error) => void>()
      const leg = { hooks, resolve, reject, open: true,
        connect: () => attempt === 'relay' ? Promise.resolve() : ready,
        getStats: () => ({ connected: leg.open, mode: attempt === 'direct' ? 'P2P' : attempt === 'turn' ? 'TURN' : 'Relay' }),
        close: vi.fn(async (error?: Error) => { leg.open = false; for (const cb of handlers) cb(error) }),
        onClose: (cb: (error?: Error) => void) => { handlers.add(cb); return () => handlers.delete(cb) },
      }
      legs.set(attempt, leg)
      return leg as unknown as AdaptiveTransport
    })
    let chosen: unknown
    const result = connectPreferredTransport(create, abort.signal).then(value => { chosen = value }, error => { chosen = error.message })
    const direct = legs.get('direct')!
    direct.hooks.onWebRtcStarted(8000)
    if (scenario !== 'legacy') direct.hooks.onParallelConnections()
    const turn = legs.get('turn')
    const fail = (leg: any) => leg.reject(Object.assign(new Error('ICE failed'), { code: 'RTC_NEGOTIATION_FAILED' }))
    try {
      if (scenario === 'direct-first') direct.resolve()
      if (scenario === 'standby-timeout') { turn.reject(Object.assign(new Error('Control timed out'), { code: 'TRANSPORT_SETUP_FAILED' })); await vi.advanceTimersByTimeAsync(0); expect(chosen).toBeUndefined(); direct.resolve() }
      if (scenario === 'long-config') { turn.hooks.onWebRtcStarted(30000); await vi.advanceTimersByTimeAsync(27000); expect(chosen).toBeUndefined(); direct.resolve() }
      if (scenario === 'turn-first') { turn.resolve(); await vi.advanceTimersByTimeAsync(2999); expect(chosen).toBeUndefined(); direct.resolve() }
      if (scenario === 'turn-window') { turn.resolve(); await vi.advanceTimersByTimeAsync(3000) }
      if (scenario === 'both-failed') { fail(direct); fail(turn) }
      if (scenario === 'legacy') { expect(legs.has('turn')).toBe(false); fail(direct); await vi.advanceTimersByTimeAsync(0); expect(direct.close).toHaveBeenCalled(); legs.get('turn').resolve() }
      if (scenario === 'cancel') abort.abort()
      if (scenario === 'auth-error') direct.reject(new Error('Unauthorized'))
      if (scenario === 'deadline') await vi.advanceTimersByTimeAsync(25000)
      if (scenario === 'standby-closed') { turn.resolve(); await vi.advanceTimersByTimeAsync(0); await turn.close(); await vi.advanceTimersByTimeAsync(3000); expect(chosen).toBeUndefined(); direct.resolve() }
      if (scenario === 'standby-redirect') {
        turn.resolve()
        await vi.advanceTimersByTimeAsync(0)
        await turn.close(Object.assign(new Error('redirect'), { rediscoverGateway: true }))
        direct.resolve()
      }
      await result
      if (scenario === 'auth-error') expect(chosen).toBe('Unauthorized')
      else if (scenario === 'standby-redirect') {
        expect(chosen).toBe('redirect')
        expect(legs.has('relay')).toBe(false)
      }
      else if (scenario === 'cancel') expect(typeof chosen).toBe('string')
      else expect(chosen, scenario).toBe(legs.get(['both-failed', 'deadline'].includes(scenario) ? 'relay' : ['turn-window', 'legacy'].includes(scenario) ? 'turn' : 'direct'))
      for (const leg of legs.values()) if (leg !== chosen) expect(leg.close, scenario).toHaveBeenCalled()
      expect(vi.getTimerCount(), scenario).toBe(0)
    } finally { abort.abort(); vi.useRealTimers() }
  }
})
