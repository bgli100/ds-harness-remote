import type { StatusFeed } from '../status-stream.js'
import { reconcileCodexSteeringEchoes } from './codex-steering-echoes.js'
import { currentDesktopSessionId } from './task-notifications.js'
import type { RemoteStatus, SessionsClientServiceLike } from './types.js'

const conversationSelector = '[data-conversation-session]'
const transcriptSelector = '[data-chat-flow-kind="user"],[data-chat-flow-kind="steering"],[data-chat-flow-kind="assistant"]'

/** Repair a foreground Codex view through the native Session's own journal. */
export function installCodexEmptyHistoryRecovery(feed: StatusFeed<RemoteStatus>, sessions: SessionsClientServiceLike): () => void {
  let target: string | undefined
  let generation: number | undefined
  let timer: ReturnType<typeof setTimeout> | undefined
  let scheduledAt = 0
  let observed: ReturnType<NonNullable<SessionsClientServiceLike['binding']>>
  let unsubscribeSession: (() => void) | undefined
  let unsubscribeJournal: (() => void) | undefined
  let reopened = false
  let pages = 0
  let steeringPages = 0
  let readingSteeringHistory = false
  let loadingSince: number | undefined

  function schedule(delay = 300): void {
    const due = Date.now() + delay
    if (target === undefined || (timer !== undefined && scheduledAt <= due)) return
    clearTimeout(timer)
    scheduledAt = due
    timer = setTimeout(() => {
      timer = undefined
      reconcile()
    }, delay)
  }

  function resetBinding(): void {
    unsubscribeSession?.()
    unsubscribeSession = undefined
    unsubscribeJournal?.()
    unsubscribeJournal = undefined
    observed = undefined
    reopened = false
    pages = 0
    steeringPages = 0
    readingSteeringHistory = false
    loadingSince = undefined
  }

  function reconcile(): void {
    const id = currentDesktopSessionId()
    const binding = id?.startsWith('codex:') && sessions.retainInfo?.(id).getSnapshot().retainedBy.mainView
      ? sessions.binding?.(id) : undefined
    if (binding !== observed) {
      resetBinding()
      observed = binding
      unsubscribeSession = binding?.session.subscribe?.(() => schedule())
      unsubscribeJournal = binding?.eventSource?.subscribe?.(() => schedule())
    }
    const steering = binding?.eventSource === undefined ? undefined
      : reconcileCodexSteeringEchoes(
        binding.session as Parameters<typeof reconcileCodexSteeringEchoes>[0],
        binding.eventSource.getSnapshot().entries,
      )
    if (steering?.checkAfter !== undefined) schedule(steering.checkAfter)
    const view = Array.from(document.querySelectorAll(conversationSelector)).find(node =>
      node.getAttribute('data-conversation-session') === id && node.getClientRects().length > 0
      && node.querySelector('[data-chat-flow]') !== null)
    const state = binding?.session.getSnapshot?.()
    if (binding === undefined || state === undefined || view === undefined || state.blank === true) return
    if (Array.from(view.querySelectorAll(transcriptSelector)).some(row => row.getClientRects().length > 0)) {
      if (steering?.needsOlder && state.openState === 'open' && state.hasMore && state.historyLoadStatus === 'idle'
        && steeringPages < 4 && !readingSteeringHistory && binding.session.loadOlder !== undefined) {
        steeringPages++
        readingSteeringHistory = true
        void binding.session.loadOlder().catch(() => undefined).finally(() => {
          if (observed !== binding) return
          readingSteeringHistory = false
          schedule()
        })
      }
      return
    }

    if (state.openState === 'loading') loadingSince ??= Date.now()
    else loadingSince = undefined
    const loadingMs = loadingSince === undefined ? 0 : Date.now() - loadingSince
    const hasStoredInput = binding.eventSource?.getSnapshot().entries.some(entry => entry.event.type === 'user/message')
    const needsFreshJournal = state.openState === 'error'
      && (state.openError?.code === 'gateway/internal' || state.openError?.code === 'remote/disconnected')
      || state.openState === 'open' && (hasStoredInput || state.historyLoadStatus === 'error')
      || loadingMs >= 8_000
    if (needsFreshJournal && !reopened && binding.session.resync !== undefined) {
      reopened = true
      void binding.session.resync().catch(() => undefined).finally(() => schedule())
    } else if (state.openState === 'open' && state.hasMore && state.historyLoadStatus === 'idle'
      && pages < 3 && binding.session.loadOlder !== undefined) {
      pages++
      void binding.session.loadOlder().catch(() => undefined).finally(() => schedule())
    } else if (state.openState === 'loading' && !reopened) {
      schedule(Math.max(300, 8_000 - loadingMs))
    }
  }

  const observer = new MutationObserver(() => schedule())
  const unsubscribeList = sessions.list.subscribe(() => schedule())
  const unsubscribeStatus = feed.subscribe(status => {
    if (status.controlUnavailable === true) return
    const next = status.mode === 'remote' && status.backend === 'codex' && status.connected === true
      ? status.target?.deviceId : undefined
    if (generation === status.recoveryGeneration && next === target) return
    target = next
    generation = status.recoveryGeneration
    resetBinding()
    clearTimeout(timer)
    timer = undefined
    observer.disconnect()
    if (target !== undefined) {
      observer.observe(document.body, { childList: true, subtree: true, attributes: true, attributeFilter: ['data-conversation-session'] })
      schedule()
    }
  })

  return () => {
    target = undefined
    unsubscribeStatus()
    unsubscribeList()
    resetBinding()
    clearTimeout(timer)
    observer.disconnect()
  }
}
