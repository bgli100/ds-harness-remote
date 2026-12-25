import { record } from './virtual-values.js'

const WEEK_MINUTES = 7 * 24 * 60

interface WeeklyQuota {
  windowDurationMins: number
  usedPercent: number
  resetsAt: number | null
}

export function projectCodexWeeklyQuota(response: unknown): { weeklyQuota: WeeklyQuota | null } {
  const result = record(response)
  const byLimitId = record(result.rateLimitsByLimitId)
  for (const source of [record(result.rateLimits), record(byLimitId.codex)]) {
    for (const value of [source.primary, source.secondary]) {
      const window = record(value)
      if (window.windowDurationMins !== WEEK_MINUTES || typeof window.usedPercent !== 'number'
        || !Number.isInteger(window.usedPercent) || window.usedPercent < 0) continue
      const resetsAt = typeof window.resetsAt === 'number' && Number.isSafeInteger(window.resetsAt)
        && window.resetsAt > 0 && window.resetsAt < 8_640_000_000_000 ? window.resetsAt : null
      return { weeklyQuota: { windowDurationMins: WEEK_MINUTES, usedPercent: Math.min(100, window.usedPercent), resetsAt } }
    }
  }
  return { weeklyQuota: null }
}

const resetClock = new Intl.DateTimeFormat('zh-CN', {
  year: 'numeric', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit',
  timeZoneName: 'shortOffset', hourCycle: 'h23',
})

export function formatCodexWeeklyQuota(value: unknown): string {
  const quota = record(record(value).weeklyQuota)
  if (typeof quota.usedPercent !== 'number') return 'Codex 当前未返回周额度。'
  const reset = typeof quota.resetsAt === 'number' ? resetClock.format(new Date(quota.resetsAt * 1_000)) : '待主机返回'
  return `Codex 周额度剩余 ${100 - quota.usedPercent}%（已用 ${quota.usedPercent}%）\n重置时间 ${reset}`
}
