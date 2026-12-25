import { existsSync, statSync } from 'node:fs'
import { fileURLToPath } from 'node:url'
import type { Context } from '@deepseek-ai/cordis'
import type { DesktopReloadSelection } from './client-runtime.js'
import type { applyDesktop } from './index.js'

type Mount = (implementation: typeof applyDesktop, selection?: DesktopReloadSelection) => ReturnType<Context['plugin']>

/** A local opt-in for a Desktop whose package is intentionally replaced in place. */
export function watchDesktopBundle(
  bundleUrl: string,
  mount: Mount,
  current: typeof applyDesktop,
  captureSelection: () => DesktopReloadSelection | undefined,
  report: (message: string) => void,
): (() => Promise<void>) | undefined {
  const bundle = new URL(bundleUrl)
  const optIn = new URL('./desktop-hot-reload', bundle)
  if (bundle.protocol !== 'file:' || !existsSync(optIn)) return

  const path = fileURLToPath(bundle)
  let implementation = current
  let fiber = mount(current)
  let stopped = false
  let observed = bundleSignature(path)
  let queued: string | undefined
  let reload: Promise<void> | undefined

  async function replace(): Promise<void> {
    while (queued !== undefined && !stopped) {
      const nextUrl = new URL(bundle)
      nextUrl.searchParams.set('dsh-desktop-reload', queued)
      queued = undefined
      let next: typeof applyDesktop
      try {
        const candidate = await import(nextUrl.href) as { name?: unknown; applyDesktop?: typeof applyDesktop }
        if (candidate.name !== 'ds-harness-remote' || typeof candidate.applyDesktop !== 'function') {
          throw new Error('The replacement does not export the Desktop runtime.')
        }
        next = candidate.applyDesktop
      } catch {
        report('Remote Desktop kept the running plugin after the replacement could not be loaded.')
        continue
      }
      if (stopped) return
      const selection = captureSelection()
      await fiber.dispose()
      if (stopped) return
      try {
        fiber = mount(next, selection)
        await fiber.await()
        implementation = next
        report('Remote Desktop loaded the replacement plugin.')
      } catch {
        await fiber.dispose()
        if (stopped) return
        fiber = mount(implementation, selection)
        await fiber.await()
        report('Remote Desktop restored the previous plugin after the replacement failed to start.')
      }
    }
  }

  const poll = setInterval(() => {
    const next = bundleSignature(path)
    if (next === undefined || next === observed || !existsSync(optIn)) return
    observed = queued = next
    reload ??= replace().catch(() => report('Remote Desktop could not finish replacing the plugin.')).finally(() => {
      reload = undefined
    })
  }, 1_000)
  poll.unref()
  return async () => {
    stopped = true
    clearInterval(poll)
    await reload
    await fiber.dispose()
  }
}

function bundleSignature(path: string): string | undefined {
  try {
    const stat = statSync(path)
    return stat.isFile() ? `${stat.ino}-${stat.size}-${stat.mtimeMs}` : undefined
  } catch { return undefined }
}
