import type { Translate } from '../client-locale.js'
import type { StatusFeed } from '../status-stream.js'
import type { RemoteStatus } from './types.js'

export interface CodexSessionMenus {
  register(contribution: {
    id: string
    target: 'session'
    order: number
    resolve(target: { sessionId: string; displayTitle: string }): Array<{
      id: string; label: string; failureLabel: string; danger: true; separatorBefore: true; afterContent: true
      run(): Promise<void>
    }>
  }): () => void
}

export function installCodexSessionMenu(
  menus: CodexSessionMenus,
  status: StatusFeed<RemoteStatus>,
  control: <T>(endpoint: string, payload: unknown) => Promise<T>,
  t: Translate,
  onDeleted?: (sessionId: string) => void,
): () => void {
  return menus.register({
    id: 'ds-harness-remote.codex.delete-session',
    target: 'session',
    order: 700,
    resolve: ({ sessionId, displayTitle }) => {
      const current = status.getSnapshot()
      const targetDeviceId = current?.connectedTargetDeviceId
      if (!sessionId.startsWith('codex:') || current?.mode !== 'remote' || current.backend !== 'codex' || !targetDeviceId) return []
      return [{
        id: 'delete-codex-session',
        label: t('deleteCodexSession'),
        failureLabel: t('deleteCodexSessionFailed'),
        danger: true,
        separatorBefore: true,
        afterContent: true,
        run: async () => {
          if (!window.confirm(t('deleteCodexSessionConfirm', { title: displayTitle }))) return
          await control('codex.session.delete', { sessionId, targetDeviceId })
          const active = status.getSnapshot()
          if (active?.backend === 'codex' && active.connectedTargetDeviceId === targetDeviceId) onDeleted?.(sessionId)
        },
      }]
    },
  })
}
