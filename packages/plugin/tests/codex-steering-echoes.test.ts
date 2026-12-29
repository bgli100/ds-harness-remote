import { describe, expect, it, vi } from 'vitest'
import { reconcileCodexSteeringEchoes } from '../src/client/codex-steering-echoes.js'
import { paginateCodexNativeHistory, projectCodexNativeHistory } from '../src/codex/virtual-history.js'

const start = 1_800_000_000_000
const sent = start + 3_600_000
const now = sent + 180_000
const content = [{ type: 'text', text: 'Continue' }]
const echo = { requestId: 'desktop-steer', placement: 'steering', time: sent, text: 'Continue', attachments: [] }

function client(pendingSubmissions: Array<Omit<typeof echo, 'attachments'> & { attachments: unknown[] }> = [echo]) {
  return { getSnapshot: () => ({ pendingSubmissions }), observeSubmissionMessage: vi.fn() }
}

function page(includeDuplicate = false) {
  const items = [
    { id: 'opening', type: 'userMessage', content },
    ...Array.from({ length: 60 }, (_, index) => ({ id: `step-${index}`, type: 'reasoning', summary: ['Running'] })),
    { id: 'admitted', type: 'userMessage', content },
    ...(includeDuplicate ? [{ id: 'duplicate', type: 'userMessage', content }] : []),
  ]
  return paginateCodexNativeHistory(projectCodexNativeHistory({
    id: 'thread',
    turns: [{ id: 'turn', startedAt: start, status: 'inProgress', items }],
  }, 'codex:thread'), { maxMessages: 20 })
}

describe('Desktop Codex steering echoes', () => {
  it('settles a delivered echo from a long-turn history page without the opening event', () => {
    const history = page()
    const session = client()
    expect(history.hasMore).toBe(true)
    expect(history.records.some(({ event }) => event.type === 'turn/start')).toBe(false)

    reconcileCodexSteeringEchoes(session, history.records, now)
    reconcileCodexSteeringEchoes(session, history.records, now)
    expect(session.observeSubmissionMessage).toHaveBeenCalledTimes(1)
    expect(session.observeSubmissionMessage).toHaveBeenCalledWith(expect.objectContaining({
      id: 'admitted', source: { kind: 'user', rpcId: 'desktop-steer' },
    }), true)
  })

  it('keeps unresolved echoes when matching history is missing, ambiguous or from a different turn', () => {
    const session = client()
    expect(reconcileCodexSteeringEchoes(session, [], now)).toEqual({ needsOlder: true })
    expect(reconcileCodexSteeringEchoes(session, page(true).records, now)).toEqual({})
    const earlier = client([{ ...echo, time: start - 1 }])
    reconcileCodexSteeringEchoes(earlier, page().records, now)
    expect(earlier.observeSubmissionMessage).not.toHaveBeenCalled()
    expect(session.observeSubmissionMessage).not.toHaveBeenCalled()
  })

  it('waits for the recovery window and only settles attachment echoes by an explicit receipt', () => {
    const history = page()
    const session = client()
    expect(reconcileCodexSteeringEchoes(session, history.records, sent + 60_000)).toEqual({ checkAfter: 60_000 })
    expect(session.observeSubmissionMessage).not.toHaveBeenCalled()
    const attachmentSession = client([{ ...echo, attachments: [{ type: 'image' }] }])
    expect(reconcileCodexSteeringEchoes(attachmentSession, history.records, now)).toEqual({})
    expect(attachmentSession.observeSubmissionMessage).not.toHaveBeenCalled()
    reconcileCodexSteeringEchoes(attachmentSession, [{
      event: { type: 'user/message', data: { id: 'image', content: [{ type: 'image' }], source: {
        kind: 'user', rpcId: 'desktop-steer',
      } } },
    }], now)
    expect(attachmentSession.observeSubmissionMessage).toHaveBeenCalledTimes(1)
  })
})
