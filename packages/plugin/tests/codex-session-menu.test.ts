import { describe, expect, it, vi } from 'vitest'
import { installCodexSessionMenu, type CodexSessionMenus } from '../src/client/codex-session-menu.js'
import type { RemoteStatus } from '../src/client/types.js'
import type { StatusFeed } from '../src/status-stream.js'

describe('CodeX Desktop session menu', () => {
  it('requires confirmation before requesting permanent deletion on the captured Host', async () => {
    const confirm = vi.fn().mockReturnValueOnce(false).mockReturnValueOnce(true)
    vi.stubGlobal('window', { confirm })
    try {
      const status = { getSnapshot: () => ({ mode: 'remote', backend: 'codex', connectedTargetDeviceId: 'host' }) }
      const register = vi.fn<CodexSessionMenus['register']>(() => () => {})
      const control = vi.fn(async () => ({ deleted: true }))
      const onDeleted = vi.fn()
      installCodexSessionMenu({ register }, status as StatusFeed<RemoteStatus>, control as never, key => key, onDeleted)
      const { resolve } = register.mock.calls[0]![0]
      expect(resolve({ sessionId: 'local', displayTitle: 'Local session' })).toEqual([])
      const [action] = resolve({ sessionId: 'codex:fixture', displayTitle: 'Disposable session' })
      expect(action?.danger).toBe(true)
      await action!.run()
      expect(control).not.toHaveBeenCalled()
      expect(onDeleted).not.toHaveBeenCalled()
      await action!.run()
      expect(control.mock.calls).toEqual([['codex.session.delete', { targetDeviceId: 'host', sessionId: 'codex:fixture' }]])
      expect(onDeleted.mock.calls).toEqual([['codex:fixture']])
    } finally {
      vi.unstubAllGlobals()
    }
  })
})
