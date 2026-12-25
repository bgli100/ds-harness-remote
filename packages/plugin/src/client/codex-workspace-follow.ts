import type { StatusFeed } from '../status-stream.js'
import type { RemoteStatus } from './types.js'

type WorkspaceBaseline = NonNullable<RemoteStatus['codexWorkspaceBaseline']>

/** Restore the native workspace model through the local status carrier after a follow is lost. */
export function installCodexWorkspaceSync(
  feed: StatusFeed<RemoteStatus>,
  model: { replaceBaseline(value: WorkspaceBaseline): void },
): () => void {
  let lastApplied: string | undefined
  return feed.subscribe(status => {
    if (status.controlUnavailable === true) return
    const host = status.mode === 'remote' && status.backend === 'codex' && status.connected === true
      ? status.target?.deviceId : undefined
    const baseline = status.codexWorkspaceBaseline
    if (host === undefined || baseline === undefined) {
      lastApplied = undefined
      return
    }
    const key = JSON.stringify([host, status.recoveryGeneration, baseline])
    if (key === lastApplied) return
    lastApplied = key
    model.replaceBaseline(baseline)
  })
}
