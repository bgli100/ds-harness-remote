import type { StatusFeed } from '../status-stream.js'
import { currentDesktopSessionId } from './task-notifications.js'
import type { RemoteStatus, SessionsClientServiceLike } from './types.js'

const nativeToast = '[role="alert"][style*="--dsh-toast-hold"]'
const duplicateNotice = 'data-dsh-remote-duplicate-prompt-notice'

/** The native composer re-announces a retained prompt error whenever it mounts. */
export function installCodexPromptNoticeOnce(feed: StatusFeed<RemoteStatus>, sessions: SessionsClientServiceLike): () => void {
  const announcedErrors = new WeakSet<object>()
  const checkedToasts = new WeakSet<Element>()

  const check = (alerts: Iterable<Element>): void => {
    const sessionId = currentDesktopSessionId()
    if (!sessionId?.startsWith('codex:') || !sessions.retainInfo?.(sessionId).getSnapshot().retainedBy.mainView) return
    const promptError = sessions.binding?.(sessionId)?.session.getSnapshot?.().promptError
    const error = promptError?.error
    if (promptError?.op !== 'send' || error === undefined
      || (error.code !== 'steer-unavailable' && error.code !== 'session/steer-unavailable')) return
    const message = `${error.message} (${error.code})`
    for (const alert of alerts) {
      if (checkedToasts.has(alert) || !alert.matches(nativeToast) || alert.textContent?.trim() !== message) continue
      checkedToasts.add(alert)
      if (announcedErrors.has(error)) alert.setAttribute(duplicateNotice, '')
      else announcedErrors.add(error)
    }
  }

  // DSH's Toast portals its alert directly into body with a new element for
  // each announcement. Matching the Session's original error keeps a later
  // submission with the same text eligible for its own first notification.
  const observer = new MutationObserver(records => check(records.flatMap(record =>
    Array.from(record.addedNodes).filter((node): node is Element => node instanceof Element))))
  let observing = false
  const unsubscribe = feed.subscribe(status => {
    if (status.controlUnavailable === true) return
    const active = status.mode === 'remote' && status.backend === 'codex' && status.connected === true
    if (active === observing) return
    observing = active
    if (active) {
      observer.observe(document.body, { childList: true })
      check(Array.from(document.body.querySelectorAll(`:scope > ${nativeToast}`)))
    } else observer.disconnect()
  })

  return () => {
    unsubscribe()
    observer.disconnect()
    document.body.querySelectorAll(`[${duplicateNotice}]`).forEach(alert => alert.removeAttribute(duplicateNotice))
  }
}
