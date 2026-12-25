interface SteeringEcho {
  readonly requestId: string
  readonly placement: string
  readonly time: number
  readonly text: string
  readonly attachments: readonly unknown[]
}

interface UserMessage {
  readonly content: readonly { type: string; text?: string }[]
  readonly source: { kind: string; rpcId?: string }
}

interface Entry {
  readonly event: { type: string; time?: number; data?: unknown }
}

interface SteeringSession {
  getSnapshot?(): { readonly pendingSubmissions?: readonly SteeringEcho[] }
  observeSubmissionMessage?(message: UserMessage, admitted: boolean): void
}

/** Retire old local steering echoes through the native Session's own settlement. */
export function reconcileCodexSteeringEchoes(session: SteeringSession, entries: readonly Entry[], now = Date.now()): void {
  const observe = session.observeSubmissionMessage
  const echoes = session.getSnapshot?.().pendingSubmissions?.filter(echo => echo.placement === 'steering')
  if (observe === undefined || echoes === undefined || echoes.length === 0) return

  const receipts = new Map<string, UserMessage>()
  const turns: { start: number; end: number; messages: UserMessage[] }[] = []
  let turn: typeof turns[number] | undefined
  for (const { event } of entries) {
    if (event.type === 'turn/start' && event.time !== undefined) {
      const previous = turns.at(-1)
      if (previous !== undefined) previous.end = Math.min(previous.end, event.time)
      turn = { start: event.time, end: now, messages: [] }
      turns.push(turn)
    } else if (event.type === 'turn/end' && event.time !== undefined) {
      // An interrupted Turn may lack a completion time and repeat its start.
      // The next Turn's start then supplies the first reliable upper bound.
      if (turn !== undefined && turn.start < event.time) turn.end = event.time
      turn = undefined
    } else if (event.type === 'user/message') {
      const message = event.data as UserMessage | undefined
      if (message?.source === undefined) continue
      if (message.source.kind === 'user' && message.source.rpcId !== undefined) receipts.set(message.source.rpcId, message)
      turn?.messages.push(message)
    }
  }

  for (const echo of echoes) {
    // A journal replay can supply a real receipt even though it was installed
    // as a baseline instead of delivered as a live user/message event.
    const receipt = receipts.get(echo.requestId)
    if (receipt !== undefined) {
      observe.call(session, receipt, true)
      continue
    }

    // Older adapters assigned the Turn start time to every recorded user item.
    // Restrict recovery to old, unique, text-only echoes within that same Turn.
    if (now - echo.time < 120_000 || echo.text.length === 0 || echo.attachments.length !== 0
      || echoes.some(other => other !== echo && other.text === echo.text)) continue
    const matches = turns.filter(item => echo.time >= item.start && echo.time <= item.end)
    if (matches.length !== 1) continue
    const messages = matches[0]!.messages
    const candidates = messages.filter(message => message.source?.kind === 'user'
      && message.content?.length === 1 && message.content[0]?.type === 'text' && message.content[0].text === echo.text)
    if (candidates.length !== 1 || candidates[0] === messages[0] || candidates[0]!.source.rpcId !== undefined) continue
    const message = candidates[0]!
    observe.call(session, { ...message, source: { ...message.source, rpcId: echo.requestId } }, true)
  }
}
