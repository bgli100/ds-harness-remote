import type { Translate } from '../client-locale.js'
import type { StatusFeed } from '../status-stream.js'
import type { ClientReact, RemoteStatus } from './types.js'

type WeeklyQuota = { usedPercent: number; resetsAt: number | null }
const refreshMs = 5 * 60_000

export function createCodexWeeklyQuotaPill(React: ClientReact) {
  return function CodexWeeklyQuotaPill(props: {
    statusFeed: StatusFeed<RemoteStatus>
    readQuota: (targetDeviceId: string) => Promise<WeeklyQuota | null>
    locale: () => string
    t: Translate
  }): unknown {
    const { statusFeed, readQuota, locale, t } = props
    const status = React.useSyncExternalStore(statusFeed.subscribe, statusFeed.getSnapshot, statusFeed.getSnapshot)
    const targetId = status?.connected === true && status.mode === 'remote' && status.backend === 'codex'
      ? status.target?.deviceId : undefined
    const generation = status?.recoveryGeneration
    const [snapshot, setSnapshot] = React.useState<{ targetId: string; quota: WeeklyQuota } | undefined>(undefined)

    React.useEffect(() => {
      setSnapshot(undefined)
      if (targetId === undefined) return
      let disposed = false
      let timer: ReturnType<typeof setTimeout>
      const refresh = async (): Promise<void> => {
        try {
          const quota = await readQuota(targetId)
          if (!disposed) setSnapshot(quota === null ? undefined : { targetId, quota })
        } catch {
          // A transient read failure leaves the last reading visible until the reset time.
          if (!disposed) setSnapshot(previous => {
            const reset = previous?.quota.resetsAt
            return typeof reset === 'number' && reset * 1_000 <= Date.now() ? undefined : previous
          })
        } finally {
          if (!disposed) timer = setTimeout(() => { void refresh() }, refreshMs)
        }
      }
      void refresh()
      return () => {
        disposed = true
        clearTimeout(timer)
      }
    }, [targetId, generation, readQuota])

    if (snapshot === undefined || snapshot.targetId !== targetId) return null
    const { usedPercent, resetsAt } = snapshot.quota
    const remaining = t('codexWeeklyRemaining', { percent: 100 - usedPercent })
    const reset = resetsAt === null ? undefined : new Date(resetsAt * 1_000)
    const date = { month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', hourCycle: 'h23' } as const
    const resetLabel = reset === undefined ? undefined : t('codexWeeklyReset', {
      time: new Intl.DateTimeFormat(locale(), date).format(reset),
    })
    const title = reset === undefined ? remaining : `${remaining} · ${t('codexWeeklyReset', {
      time: new Intl.DateTimeFormat(locale(), { ...date, year: 'numeric', timeZoneName: 'shortOffset' }).format(reset),
    })}`
    return React.createElement('span', { className: 'dshRemoteWeeklyQuota', title, 'aria-label': title },
      resetLabel === undefined ? remaining : `${remaining} · ${resetLabel}`)
  }
}
