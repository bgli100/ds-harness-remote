import type { CodexPermissionPreset } from '@ds-harness-remote/protocol'
import { projectCodexModel } from '@ds-harness-remote/client-core'
import type { HarnessSessionGeneration } from '../harness-version.js'
import {
  normalizeVirtualHistoryTurnWindow,
  utf8JsonByteLength,
  VirtualHistoryResponseTooLargeError,
  type VirtualHistoryTurnWindow,
} from '../virtual-history-pagination.js'
import { collectImageBlocks, promptDigest } from './codex-image-codec.js'
import { codexPermissionPresetFromRecovery, codexPermissionPresetFromResponse } from './permissions.js'
import type { CodexModelDirectory, CodexModelSelection } from './virtual-catalog.js'
import { CODEX_PROVIDER, modelSelectionProjection } from './virtual-catalog.js'
import type { CodexImageAttachmentEntry, FollowState, PendingApproval, StreamedBlock } from './virtual-contract.js'
import type { CodexUsageState } from './virtual-usage.js'
import { parseCodexTokenUsage, usageProjectionValues } from './virtual-usage.js'
import {
  AsyncValueQueue,
  CODEX_IMAGE_ATTACHMENT_PREFIX,
  codexImageLimitsProjection,
  isCodexPermissionPreset,
  sessionIdFromAddress,
} from './virtual-contract.js'
import type { CodexNativeHistoryPage, NativeEvent, ProjectedNativeEvent, ToolEventView } from './virtual-history.js'
import {
  adaptEventData,
  appendBoundedText,
  commandText,
  fileChangeResult,
  isAssistantItem,
  isSurfaceEvent,
  isToolItemType,
  itemEvents,
  itemText,
  sanitizedFileChanges,
  shiftHistoryPage,
  toolResultContentReplacement,
  toolResultEvent,
} from './virtual-history.js'
import { turnEndReason } from './turn-end-reason.js'
import type { CodexClientLike, JsonRecord } from './virtual-values.js'
import { array, errorCode, integer, isRecord, nativeThreadId, optionalPositiveInteger, record, string } from './virtual-values.js'

const MAX_OPENING_BACKFILL_PAGES = 3
const MAX_OPENING_HISTORY_BYTES = 1024 * 1024

function hasOpeningTranscript(history: CodexNativeHistoryPage, minimumTurns: number): boolean {
  if (minimumTurns > 1 && history.records.filter(({ event }) => event.type === 'turn/start').length < minimumTurns) {
    return false
  }
  const stepStarts = new Set<string>()
  return history.records.some(({ event }) => {
    const data = record(event.data)
    if (event.type === 'step/start') {
      stepStarts.add(`${data.turn}:${data.step}`)
      return false
    }
    if (event.type !== 'user/message' && event.type !== 'assistant/message') return false
    // The desktop groups assistant messages under their Step start. A
    // truncated tail can contain their text without rendering any of it.
    if (event.type === 'assistant/message' && !stepStarts.has(`${data.turn}:${data.step}`)) return false
    const message = event.type === 'user/message' ? data : record(data.message)
    return array(message.content).map(record).some(block =>
      block.type === 'text'
        ? Boolean(string(block.text)?.trim())
        : block.type === 'image' || block.type === 'file',
    )
  })
}

/** Collaborates with one CodexVirtualHarness; never creates a second session or connection state. */
export interface CodexLiveProjectionContext {
  readonly readHistoryPage: (threadId: string, page: { beforeSeq?: number; throughSeq?: number; maxMessages?: number; turnWindow?: VirtualHistoryTurnWindow; }, signal?: AbortSignal) => Promise<CodexNativeHistoryPage>
  readonly models: (signal?: AbortSignal) => Promise<CodexModelDirectory>
  readonly pendingRequestIds: Map<string, string>
  readonly follows: Set<FollowState>
  readonly sessionTitle: (sessionId: string) => string | null
  readonly modelSelection: (sessionId: string, directory?: CodexModelDirectory) => CodexModelSelection
  readonly permissionsProjection: (sessionId: string) => unknown
  readonly permissionSelection: (sessionId: string) => CodexPermissionPreset | undefined
  readonly sessionGeneration: HarnessSessionGeneration
  readonly client: CodexClientLike
  readonly closed: boolean
  readonly rememberOpenedSession: (sessionId: string) => void
  readonly forgetDeletedSession: (sessionId: string) => void
  readonly nextProjectionSeq: () => number
  readonly updateThreadName: (threadId: string, name: string) => void
  readonly publishSessionTitle: (sessionId: string, title: string | null, seq: number) => void
  readonly publishProjection: (sessionId: string, key: string, value: unknown, seq: number) => void
  readonly usageState: (sessionId: string) => CodexUsageState | undefined
  readonly updateUsageState: (sessionId: string, state: CodexUsageState) => void
  readonly setPermissionSelection: (sessionId: string, preset: CodexPermissionPreset | undefined) => void
  readonly releasePermission: (sessionId: string) => void
  readonly emitRemoteEvent: (event: string, args: unknown[]) => void
  readonly selectedModels: Map<string, CodexModelSelection>
  readonly refreshAndPublishWorkspaces: (force?: boolean) => Promise<void>
  readonly pendingApprovals: Map<string, PendingApproval>
  readonly emitApproval: (input: { eventId: string; agentId: string; request: JsonRecord; }) => void
  readonly imageAttachments: Map<string, CodexImageAttachmentEntry>
  readonly openJournal: (threadId: string, cursor: number) => number
  readonly advanceJournal: (threadId: string, seq: number) => void
  readonly invalidateThreadHistory?: (threadId: string) => void
  readonly rememberSteerReceipt: (threadId: string, turnId: string, itemId: string, requestId: string) => void
}

export class CodexLiveProjection {
  private readonly permissionRefreshes = new WeakSet<FollowState>()
  private readonly steers = new Map<string, { sessionId: string; turnId: string; digest: string; itemId?: string }>()

  constructor(private readonly context: CodexLiveProjectionContext) {}

  async steer(sessionId: string, turnId: string, input: JsonRecord[], requestId: string | undefined, signal: AbortSignal) {
    const request = { sessionId, turnId, digest: promptDigest(input) }
    if (requestId) {
      if (this.steers.size >= 128) this.steers.delete(this.steers.keys().next().value!)
      this.steers.set(requestId, request)
    }
    try {
      await this.context.client.request('turn/steer', { threadId: nativeThreadId(sessionId), expectedTurnId: turnId, input }, signal)
    } catch (error) {
      if (requestId && this.steers.get(requestId) === request) this.steers.delete(requestId)
      throw error
    }
  }

  private steerRequestId(follow: FollowState, item: JsonRecord, itemId: string): string | undefined {
    const candidates = [...this.steers].filter(([, request]) =>
      request.sessionId === follow.sessionId && request.turnId === follow.activeTurnId)
    if (!candidates.length) return undefined
    const observed = candidates.find(([, request]) => request.itemId === itemId)
    if (observed) return observed[0]
    const digest = promptDigest(item.content ?? item.input ?? item.text)
    const matched = candidates.find(([, request]) => request.itemId === undefined && request.digest === digest)
    if (matched) {
      matched[1].itemId = itemId
      this.context.rememberSteerReceipt(follow.threadId, matched[1].turnId, itemId, matched[0])
    }
    return matched?.[0]
  }

  async sessionFollow(request: JsonRecord, signal: AbortSignal): Promise<AsyncIterable<unknown>> {
    const sessionId = sessionIdFromAddress(record(request.address))
    const threadId = nativeThreadId(sessionId)
    const sessionGeneration = this.context.sessionGeneration
    // History and model metadata are independent reads. The workspace catalog
    // is refreshed after the stream is ready so a slow project/thread index
    // cannot delay the first session snapshot.
    const historyPromise = this.readOpeningHistory(threadId, {
      maxMessages: optionalPositiveInteger(request.maxMessages) ?? optionalPositiveInteger(request.limit),
      turnWindow: normalizeVirtualHistoryTurnWindow(request.turnWindow),
    }, signal).catch(error => {
      if (error instanceof VirtualHistoryResponseTooLargeError) {
        throw Object.assign(new Error(error.message), {
          isDSHRemoteError: true as const,
          code: 'response-too-large',
          retryable: false as const,
          details: { actualBytes: error.actualBytes, maxBytes: error.maxBytes },
        })
      }
      if (error instanceof Error && errorCode(error) === 'RESPONSE_TOO_LARGE') {
        throw Object.assign(new Error(error.message), {
          isDSHRemoteError: true as const,
          code: 'response-too-large',
          retryable: false as const,
          details: 'details' in error && isRecord(error.details) ? error.details : {},
        })
      }
      throw error
    })
    const directoryPromise = this.context.models(signal).catch(() => undefined)
    const [page, directory] = await Promise.all([historyPromise, directoryPromise])
    signal.throwIfAborted()
    const hint = page.lastConfirmedPermissionPreset
    if (page.permissionPreset === null && typeof hint === 'string' && isCodexPermissionPreset(hint)
      && !page.activeTurnId && !page.goalActive && this.context.permissionSelection(sessionId) === undefined) {
      const result = await this.context.client.request('thread/resume', { threadId, restoreLastConfirmed: true }, signal)
        .catch(() => undefined)
      signal.throwIfAborted()
      const confirmed = codexPermissionPresetFromRecovery(result)
      if (confirmed && !this.context.closed) {
        this.context.invalidateThreadHistory?.(threadId)
        this.context.setPermissionSelection(sessionId, confirmed)
      }
    }
    const history = shiftHistoryPage(page, this.context.openJournal(threadId, page.cursor))
    const subscription = new AbortController()
    const followSignal = AbortSignal.any([signal, subscription.signal])
    const queue = new AsyncValueQueue(followSignal)
    const follow: FollowState = {
      sessionId,
      threadId,
      permissionRefreshPending: page.permissionPreset === null,
      sessionGeneration,
      queue,
      nextSeq: history.cursor + 1,
      turn: history.nextTurn,
      step: 1,
      stepOpen: history.activeTurnId !== undefined,
      goalActive: history.goalActive,
      startedItems: new Set(),
      completedItems: new Set(history.records.flatMap(({ event }) => {
        const data = record(event.data)
        const id = event.type === 'user/message' ? string(data.id)
          : undefined
        return id === undefined ? [] : [id]
      })),
      deliveredUserItems: new Set(history.records.flatMap(({ event }) => {
        const id = event.type === 'user/message' ? string(record(event.data).id) : undefined
        return id === undefined ? [] : [id]
      })),
      streamedBlocks: new Map(),
      nextBlockIndex: 0,
      streamActive: false,
      assistantStreamRevision: 0,
      liveItems: new Map(),
      liveToolOutput: new Map(),
      liveToolResultSeq: new Map(),
      pendingToolImages: [],
      requestId: this.context.pendingRequestIds.get(sessionId),
      ...(history.activeTurnId === undefined ? {} : { activeTurnId: history.activeTurnId }),
      completedTurnId: history.records.reduce<string | undefined>((latest, { event }) =>
        event.type === 'turn/end' ? string(record(event.data).nativeTurnId) ?? latest : latest, undefined),
    }
    if (follow.stepOpen) {
      for (const { event } of history.records) {
        const data = record(event.data)
        if (data.turn !== follow.turn) continue
        follow.step = integer(data.step) ?? follow.step
        if (event.type === 'tool/result') {
          const callId = string(record(record(data.message).source).callId)
          if (callId !== undefined) {
            follow.startedItems.add(callId)
            follow.liveToolResultSeq.set(callId, event.seq)
          }
        }
        if (event.type !== 'assistant/message') continue
        // A completed step's tools may be repeated in turn/completed. Only
        // the open step can still have a partial result to replace.
        for (const id of follow.liveToolResultSeq.keys()) follow.completedItems.add(id)
        follow.liveToolResultSeq.clear()
        if (follow.stepMessageId !== undefined) follow.completedItems.add(follow.stepMessageId)
        follow.stepMessageId = string(record(data.message).id)
      }
    }
    const snapshot = {
      type: 'snapshot',
      header: history.header,
      cursor: history.cursor,
      records: history.records,
      hasMore: history.hasMore,
      projections: {
        asOfSeq: history.cursor,
        values: {
          title: this.context.sessionTitle(sessionId) ?? history.header.title ?? null,
          sessionListMetadata: { blank: history.cursor < 0, lastPromptAt: null },
          modelSelection: modelSelectionProjection(this.context.modelSelection(sessionId, directory), this.context.selectedModels.get(sessionId)),
          permissions: this.context.permissionsProjection(sessionId),
          imageLimits: codexImageLimitsProjection(),
          ...usageProjectionValues(this.context.usageState(sessionId)),
        },
      },
      ...(sessionGeneration === 'v3' ? { assistantStream: { revision: 0 } } : {}),
    }
    this.context.follows.add(follow)
    follow.close = async () => { subscription.abort() }
    // History and permissions are already available. A delayed live open
    // must not leave the native Session stuck before its first snapshot.
    const liveReady = this.openLiveFollow(follow, followSignal, page.permissionPreset === null && hint === undefined)
    void liveReady.catch(() => undefined)
    this.context.rememberOpenedSession(sessionId)
    const follows = this.context.follows
    return {
      async *[Symbol.asyncIterator]() {
        try {
          followSignal.throwIfAborted()
          yield snapshot
          await liveReady
          yield* queue
        } finally {
          follows.delete(follow)
          queue.close()
          void follow.close?.().catch(() => undefined)
        }
      },
    }
  }

  private async openLiveFollow(follow: FollowState, signal: AbortSignal, refreshPermissions: boolean): Promise<void> {
    let streamClosedBeforeReady = false
    let lastFrameAt = Date.now()
    let stopStatusChecks = () => {}
    try {
      const stream = await this.context.client.subscribe(follow.threadId,
        frame => {
          lastFrameAt = Date.now()
          if (!signal.aborted) this.acceptCodexFrame(follow, frame, signal)
        },
        signal,
        () => {
          streamClosedBeforeReady = true
          stopStatusChecks()
          this.closeFollowAfterRemoteStreamClosed(follow)
        })
      if (this.context.closed || signal.aborted || streamClosedBeforeReady) {
        await stream.close().catch(() => undefined)
        signal.throwIfAborted()
        throw new Error(streamClosedBeforeReady ? 'The CodeX remote stream closed before ready.' : 'The CodeX virtual Harness is closed.')
      }
      const timer = setInterval(() => {
        if (follow.activeTurnId !== undefined && Date.now() - lastFrameAt >= 10_000) {
          void this.checkThreadActivity(follow, signal)
        }
      }, 15_000)
      timer.unref()
      stopStatusChecks = () => {
        clearInterval(timer)
        signal.removeEventListener('abort', stopStatusChecks)
      }
      signal.addEventListener('abort', stopStatusChecks, { once: true })
      follow.close = () => {
        stopStatusChecks()
        this.invalidateReleasedPermission(follow)
        return stream.close()
      }
      if (follow.activeTurnId !== undefined || follow.sessionGeneration === 'v3') void this.checkThreadActivity(follow, signal)
      if (refreshPermissions) void this.refreshLoadedPermission(follow, signal)
      if (follow.goalActive) this.context.emitRemoteEvent('api-session/status', [follow.sessionId, true])
      void this.context.refreshAndPublishWorkspaces().catch(() => undefined)
    } catch (error) {
      this.context.follows.delete(follow)
      follow.queue.close()
      throw error
    }
  }

  private async readOpeningHistory(
    threadId: string,
    options: { maxMessages?: number; turnWindow?: VirtualHistoryTurnWindow },
    signal: AbortSignal,
  ): Promise<CodexNativeHistoryPage> {
    let history = await this.context.readHistoryPage(threadId, options, signal)
    // The byte limit can leave just a new prompt or tool events in a view
    // that requested multiple turns. Include recent transcript context while
    // keeping the opening journal contiguous for live and paged events.
    const minimumTurns = typeof options.turnWindow === 'object' && (options.turnWindow.minTurns ?? 1) > 1 ? 2 : 1
    const backfillSignal = AbortSignal.any([signal, AbortSignal.timeout(1_500)])
    for (let page = 0; page < MAX_OPENING_BACKFILL_PAGES && history.hasMore && !hasOpeningTranscript(history, minimumTurns); page += 1) {
      const beforeSeq = history.records[0]?.event.seq
      if (beforeSeq === undefined || beforeSeq <= 0) break
      const older = await this.context.readHistoryPage(threadId, { ...options, beforeSeq }, backfillSignal).catch(() => undefined)
      signal.throwIfAborted()
      if (older?.records.at(-1)?.event.seq !== beforeSeq - 1) break
      const combined = { ...history, records: [...older.records, ...history.records], hasMore: older.hasMore }
      if (utf8JsonByteLength(combined) > MAX_OPENING_HISTORY_BYTES) break
      history = combined
    }
    return history
  }

  private async refreshLoadedPermission(follow: FollowState, signal: AbortSignal): Promise<void> {
    if (!follow.permissionRefreshPending || this.context.permissionSelection(follow.sessionId) !== undefined
      || this.permissionRefreshes.has(follow)) return
    const turnId = follow.activeTurnId
    this.permissionRefreshes.add(follow)
    try {
      const result = await this.context.client.request('thread/resume', { threadId: follow.threadId, restoreLastConfirmed: true }, signal)
      if (signal.aborted || this.context.closed || !this.context.follows.has(follow)
        || this.context.permissionSelection(follow.sessionId) !== undefined) return
      const confirmed = codexPermissionPresetFromRecovery(result)
      if (confirmed === undefined) return
      this.context.invalidateThreadHistory?.(follow.threadId)
      this.context.setPermissionSelection(follow.sessionId, confirmed)
    } catch {
      // A report can become available when the next turn starts.
    } finally {
      this.permissionRefreshes.delete(follow)
      if (!signal.aborted && this.context.follows.has(follow)
        && follow.activeTurnId !== undefined && follow.activeTurnId !== turnId) {
        void this.refreshLoadedPermission(follow, signal)
      }
    }
  }

  private acceptCodexFrame(follow: FollowState, frame: { method: string; params: unknown }, signal: AbortSignal): void {
    const params = record(frame.params)
    if (frame.method === 'thread/deleted' && params.threadId === follow.threadId) {
      this.context.forgetDeletedSession(follow.sessionId)
      return
    }
    if (frame.method === 'thread/name/updated') {
      const name = string(params.threadName) ?? string(params.name)
      if (name !== undefined) this.publishThreadName(follow, name)
      return
    }
    if (frame.method === 'thread/settings/updated') {
      this.context.invalidateThreadHistory?.(follow.threadId)
      const preset = codexPermissionPresetFromResponse(params)
      this.context.setPermissionSelection(follow.sessionId, preset)
      return
    }
    if (frame.method === 'thread/tokenUsage/updated') {
      // Usage does not change thread history, so this branch stays above the
      // history invalidation below. Malformed frames are ignored silently:
      // usage is advisory display data, never a fail-closed surface.
      const usage = parseCodexTokenUsage(params)
      if (usage !== undefined) {
        this.context.updateUsageState(follow.sessionId, usage)
        this.context.publishProjection(follow.sessionId, 'tokenUsage', usage.tokenUsage, this.context.nextProjectionSeq())
        // Explicit invalidation: projection application is merge-only, so a
        // notification without a last-turn breakdown must clear the previous
        // window share instead of leaving a stale near-full reading.
        this.context.publishProjection(
          follow.sessionId,
          'contextPressure',
          usage.contextPressure ?? null,
          this.context.nextProjectionSeq(),
        )
      }
      return
    }
    this.context.invalidateThreadHistory?.(follow.threadId)
    if (frame.method === 'thread/closed' || (frame.method === 'thread/status/changed' && record(params.status).type === 'notLoaded')) {
      follow.permissionRefreshPending = true
      this.context.releasePermission(follow.sessionId)
      return
    }
    if (frame.method === 'dsh/goalStatus' && typeof params.goalActive === 'boolean') {
      follow.goalActive = params.goalActive
      this.context.emitRemoteEvent('api-session/status', [follow.sessionId, follow.goalActive || follow.stepOpen])
      return
    }
    if (frame.method === 'turn/started') {
      const turn = record(params.turn)
      const turnId = string(turn.id)
      if (turnId !== undefined && (turnId === follow.activeTurnId || turnId === follow.completedTurnId)) return
      const turnModel = projectCodexModel(turn)
      if (turnModel.model !== undefined) {
        const selected: CodexModelSelection = {
          provider: CODEX_PROVIDER,
          model: turnModel.model,
          ...(turnModel.reasoningEffort === undefined ? {} : { reasoningEffort: turnModel.reasoningEffort }),
        }
        this.context.selectedModels.set(follow.sessionId, selected)
        this.context.publishProjection(
          follow.sessionId,
          'modelSelection',
          modelSelectionProjection(this.context.modelSelection(follow.sessionId), selected),
          this.context.nextProjectionSeq(),
        )
      }
      if (follow.stepOpen && follow.activeTurnId !== undefined && turn.id === follow.activeTurnId) return
      this.endAssistantAttempt(follow, { kind: 'abandoned' })
      this.resetLiveTurn(follow)
      follow.turn += 1
      follow.activeTurnId = turnId
      void this.refreshLoadedPermission(follow, signal)
      follow.requestId = this.context.pendingRequestIds.get(follow.sessionId)
      follow.stepOpen = true
      this.pushEvent(follow, 'turn/start', { turn: follow.turn })
      this.pushEvent(follow, 'step/start', { turn: follow.turn, step: follow.step })
      this.context.emitRemoteEvent('api-session/status', [follow.sessionId, true])
      for (const item of array(turn.items)) this.acceptCompletedItem(follow, record(item), false)
      return
    }
    if (frame.method === 'item/started' || frame.method === 'item/completed') {
      const turnId = string(params.turnId)
      if (turnId !== undefined && follow.activeTurnId !== undefined && turnId !== follow.activeTurnId) return
      const item = record(params.item)
      const itemId = string(item.id)
      if (frame.method === 'item/started' && itemId !== undefined) {
        follow.startedItems.add(itemId)
        follow.liveItems.set(itemId, item)
        if (isToolItemType(string(item.type))) this.ensureToolStarted(follow, item)
      }
      if (frame.method === 'item/completed') this.acceptCompletedItem(follow, item, true)
      return
    }
    if (frame.method === 'item/agentMessage/delta') {
      const itemId = string(params.itemId) ?? `assistant:${follow.turn}`
      const delta = string(params.delta)
      if (delta === undefined) return
      this.appendStreamDelta(follow, `agent:${itemId}`, itemId, 'text', delta)
      return
    }
    if (frame.method === 'item/reasoning/summaryPartAdded') {
      const itemId = string(params.itemId)
      if (itemId !== undefined) this.ensureStreamBlock(
        follow,
        `reasoning-summary:${itemId}:${integer(params.summaryIndex) ?? 0}`,
        itemId,
        'reasoning',
      )
      return
    }
    if (frame.method === 'item/reasoning/summaryTextDelta'
      || frame.method === 'item/reasoning/textDelta'
      || frame.method === 'item/plan/delta') {
      const itemId = string(params.itemId)
      const delta = string(params.delta)
      if (itemId === undefined || delta === undefined) return
      const key = frame.method === 'item/plan/delta'
        ? `plan:${itemId}`
        : frame.method === 'item/reasoning/summaryTextDelta'
          ? `reasoning-summary:${itemId}:${integer(params.summaryIndex) ?? 0}`
          : `reasoning-content:${itemId}:${integer(params.contentIndex) ?? 0}`
      this.appendStreamDelta(follow, key, itemId, 'reasoning', delta)
      return
    }
    if (frame.method === 'turn/plan/updated') {
      const todos = array(params.plan).flatMap(value => {
        const item = record(value)
        const content = string(item.step)
        if (content === undefined) return []
        const status = item.status === 'inProgress'
          ? 'in_progress'
          : item.status === 'completed' ? 'completed' : 'pending'
        return [{ content, status }]
      })
      this.pushEvent(follow, 'todo/write', { todos })
      return
    }
    if (frame.method === 'item/commandExecution/outputDelta'
      || frame.method === 'item/fileChange/outputDelta'
      || frame.method === 'item/mcpToolCall/progress') {
      const itemId = string(params.itemId)
      const delta = frame.method === 'item/mcpToolCall/progress'
        ? string(params.message)
        : string(params.delta)
      if (itemId === undefined || delta === undefined) return
      const type = frame.method === 'item/commandExecution/outputDelta'
        ? 'commandExecution'
        : frame.method === 'item/fileChange/outputDelta' ? 'fileChange' : 'mcpToolCall'
      const item = follow.liveItems.get(itemId) ?? { id: itemId, type, status: 'inProgress' }
      follow.liveItems.set(itemId, item)
      this.ensureToolStarted(follow, item)
      const separator = frame.method === 'item/mcpToolCall/progress' && follow.liveToolOutput.has(itemId) ? '\n' : ''
      const output = appendBoundedText(follow.liveToolOutput.get(itemId) ?? '', `${separator}${delta}`)
      follow.liveToolOutput.set(itemId, output)
      this.emitToolResult(follow, item, output)
      return
    }
    if (frame.method === 'item/fileChange/patchUpdated') {
      const itemId = string(params.itemId)
      if (itemId === undefined) return
      const previous = follow.liveItems.get(itemId) ?? { id: itemId, type: 'fileChange', status: 'inProgress' }
      const item = { ...previous, changes: sanitizedFileChanges(params.changes) }
      follow.liveItems.set(itemId, item)
      this.ensureToolStarted(follow, item)
      this.emitToolResult(follow, item, fileChangeResult(item))
      return
    }
    if (frame.method === 'thread/status/changed') {
      const status = record(params.status)
      if (status.type === 'idle' || status.type === 'systemError' || status.type === 'notLoaded') {
        if (follow.activeTurnId !== undefined) {
          void this.recoverTerminalTurn(follow, follow.activeTurnId)
        } else {
          this.context.emitRemoteEvent('api-session/status', [follow.sessionId, follow.goalActive === true])
        }
      }
      return
    }
    if (frame.method === 'model/rerouted') {
      const model = string(params.toModel)
      if (model === undefined) return
      const previous = this.context.selectedModels.get(follow.sessionId)
      const selected: CodexModelSelection = {
        provider: CODEX_PROVIDER,
        model,
        ...(previous?.reasoningEffort === undefined ? {} : { reasoningEffort: previous.reasoningEffort }),
      }
      this.context.selectedModels.set(follow.sessionId, selected)
      this.pushEvent(follow, 'request/context', { provider: CODEX_PROVIDER, model })
      this.context.publishProjection(follow.sessionId, 'modelSelection',
        modelSelectionProjection(this.context.modelSelection(follow.sessionId), selected), this.context.nextProjectionSeq())
      return
    }
    if (frame.method === 'turn/completed') {
      this.finishTurn(follow, record(params.turn))
      return
    }
    if (frame.method === 'item/commandExecution/requestApproval'
      || frame.method === 'item/fileChange/requestApproval') {
      const requestHandle = string(params.requestHandle)
      if (requestHandle === undefined) return
      const command = commandText(params.command)
      this.context.pendingApprovals.set(requestHandle, { requestHandle, sessionId: follow.sessionId })
      this.context.emitApproval({
        eventId: requestHandle,
        agentId: follow.sessionId,
        request: {
          toolName: frame.method.includes('fileChange') ? 'CodeX file change' : 'CodeX command',
          ...(command === undefined ? {} : { reason: command }),
        },
      })
    }
  }

  private async checkThreadActivity(follow: FollowState, signal: AbortSignal): Promise<void> {
    const { activeTurnId, turn } = follow
    try {
      const reply = record(await this.context.client.request('thread/read', {
        threadId: follow.threadId, includeTurns: false,
      }, AbortSignal.any([signal, AbortSignal.timeout(5_000)])))
      const thread = record(reply.thread)
      const status = record(thread.status).type
      if (thread.id !== follow.threadId || signal.aborted || !this.context.follows.has(follow)
        || follow.activeTurnId !== activeTurnId || follow.turn !== turn) return
      const name = string(thread.name)
      if (name !== undefined && name.trim() !== '') this.publishThreadName(follow, name)
      if (status === 'idle' || status === 'notLoaded' || status === 'systemError') {
        if (activeTurnId === undefined) this.context.emitRemoteEvent('api-session/status', [follow.sessionId, follow.goalActive === true])
        else await this.recoverTerminalTurn(follow, activeTurnId)
      }
    } catch {
      // The live subscription remains usable during a transient probe failure.
    }
  }

  private publishThreadName(follow: FollowState, name: string): void {
    const title = name.trim() === '' ? null : name.slice(0, 256)
    if (title === this.context.sessionTitle(follow.sessionId)) return
    this.context.updateThreadName(follow.threadId, name)
    this.context.publishSessionTitle(follow.sessionId, title, this.context.nextProjectionSeq())
  }

  private async recoverTerminalTurn(follow: FollowState, activeTurnId: string): Promise<void> {
    if (follow.recoveringTurnId === activeTurnId) return
    follow.recoveringTurnId = activeTurnId
    try {
      const response = record(await this.context.client.request('thread/read', {
        threadId: follow.threadId, includeTurns: true,
      }, AbortSignal.timeout(5_000)))
      const thread = record(response.thread)
      if (thread.id !== follow.threadId || !this.context.follows.has(follow) || follow.activeTurnId !== activeTurnId) return
      const turn = array(thread.turns).map(record).find(item => item.id === activeTurnId)
      if (turn && ['completed', 'failed', 'interrupted', 'cancelled', 'canceled', 'aborted'].includes(string(turn.status) ?? '')) {
        this.finishTurn(follow, turn)
      }
    } catch {
      // Idle alone cannot distinguish completion from failure or interruption.
    } finally {
      if (follow.recoveringTurnId === activeTurnId) delete follow.recoveringTurnId
      if (follow.activeTurnId === activeTurnId && this.context.follows.has(follow)) {
        this.context.emitRemoteEvent('api-session/status', [follow.sessionId, follow.goalActive === true])
      }
    }
  }

  private finishTurn(follow: FollowState, turn: JsonRecord): void {
    const id = string(turn.id)
    if (id !== undefined && (id === follow.completedTurnId
      || (follow.activeTurnId !== undefined && id !== follow.activeTurnId))) return
    for (const item of array(turn.items)) this.acceptCompletedItem(follow, record(item), true)
    if (follow.stepOpen) {
      this.closeAllStreamBlocks(follow)
      if (follow.streamActive) this.finishStream(follow)
      this.endAssistantAttempt(follow, { kind: 'abandoned' })
      this.pushEvent(follow, 'step/end', { turn: follow.turn, step: follow.step })
      follow.stepOpen = false
    }
    this.pushEvent(follow, 'turn/end', { turn: follow.turn, reason: turnEndReason(turn) })
    this.context.emitRemoteEvent('api-session/status', [follow.sessionId, follow.goalActive === true])
    this.context.emitRemoteEvent('api-session/activity', [follow.sessionId, Date.now()])
    follow.completedTurnId = id ?? follow.activeTurnId
    follow.activeTurnId = undefined
    this.context.pendingRequestIds.delete(follow.sessionId)
    void this.context.refreshAndPublishWorkspaces(true)
  }

  acceptCompletedItem(follow: FollowState, item: JsonRecord, settleAssistant: boolean): void {
    const itemId = string(item.id) ?? `item:${follow.nextSeq}`
    if (follow.completedItems.has(itemId)) return
    const type = string(item.type)
    if (type === 'agentMessage' && !settleAssistant) return
    if (isAssistantItem(type)) this.prepareAssistantStep(follow, itemId)
    follow.completedItems.add(itemId)
    let requestId: string | undefined
    if (type === 'userMessage') {
      if (follow.deliveredUserItems.has(itemId)) return
      // A replayed item may arrive after turn/started reset the per-turn state.
      if (follow.deliveredUserItems.size >= 4096) follow.deliveredUserItems.delete(follow.deliveredUserItems.values().next().value!)
      follow.deliveredUserItems.add(itemId)
      requestId = this.steerRequestId(follow, item, itemId)
      if (requestId === undefined) {
        requestId = follow.requestId
        follow.requestId = undefined
      }
    }
    this.closeItemStreamBlocks(follow, itemId, itemText(item))
    if (isAssistantItem(type) && follow.streamActive && follow.streamedBlocks.size === 0) this.finishStream(follow)
    const supplementalImages = type === 'agentMessage' ? follow.pendingToolImages : []
    let assistantMessageSeq: number | undefined
    for (const event of itemEvents(
      item,
      follow.turn,
      follow.step,
      requestId,
      this.context.modelSelection(follow.sessionId),
      follow.sessionId,
      supplementalImages,
      images => {
        this.cacheImageBlocks(follow.sessionId, images)
        follow.pendingToolImages.push(...images)
      },
    )) {
      if (event.type === 'tool/call' && follow.startedItems.has(itemId)) continue
      if (event.type === 'tool/result') this.pushToolResult(follow, itemId, event)
      else {
        const seq = this.pushEvent(follow, event.type, event.data, event.view)
        if (event.type === 'assistant/message') assistantMessageSeq = seq
      }
    }
    if (assistantMessageSeq !== undefined) {
      follow.stepMessageId = itemId
      this.endAssistantAttempt(follow, {
        kind: 'committed',
        eventType: 'assistant/message',
        seq: assistantMessageSeq,
      })
    }
    if (type === 'agentMessage' && supplementalImages.length > 0) follow.pendingToolImages = []
    follow.liveItems.delete(itemId)
    follow.liveToolOutput.delete(itemId)
    follow.liveToolResultSeq.delete(itemId)
    follow.liveToolResultSeq.delete(`${itemId}:call`)
  }

  pushEvent(
    follow: FollowState,
    type: string,
    data: unknown,
    view?: ToolEventView,
    placement?: { replaceSeq: number },
  ): number {
    const seq = follow.nextSeq++
    this.context.advanceJournal(follow.threadId, seq)
    const event: NativeEvent = {
      type,
      seq,
      time: Date.now(),
      data: adaptEventData(
        type,
        type === 'assistant/message' && follow.sessionGeneration === 'v3' && follow.assistantAttempt !== undefined
          ? { ...record(data), stream: follow.assistantAttempt.stream }
          : data,
        follow.sessionGeneration,
      ),
      ...(isSurfaceEvent(type)
        ? placement === undefined
          ? { surfaceOp: 'append' as const }
          : {
            surfaceOp: follow.sessionGeneration === 'v3'
              ? { op: 'replace' as const, startSeq: placement.replaceSeq, endSeq: placement.replaceSeq }
              : { op: 'replace' as const, start: placement.replaceSeq, end: placement.replaceSeq },
            sourceEventSeqs: [placement.replaceSeq],
          }
        : {}),
    }
    this.cacheImageBlocks(follow.sessionId, event.data)
    follow.queue.push({
      type: 'event',
      event,
      ...(view === undefined ? {} : { view }),
    })
    return seq
  }

  cacheImageBlocks(sessionId: string, value: unknown): void {
    for (const block of collectImageBlocks(value)) {
      const attachment = record(block.attachment)
      const attachmentId = string(attachment.attachmentId)
      const data = string(block.data)
      if (attachmentId === undefined || data === undefined || !attachmentId.startsWith(CODEX_IMAGE_ATTACHMENT_PREFIX)) continue
      this.context.imageAttachments.set(attachmentId, { sessionId, attachment, data })
    }
  }

  private prepareAssistantStep(follow: FollowState, itemId: string): void {
    if (follow.stepMessageId === undefined || follow.stepMessageId === itemId) return
    follow.completedItems.add(follow.stepMessageId)
    this.pushEvent(follow, 'step/end', { turn: follow.turn, step: follow.step })
    follow.step += 1
    follow.stepMessageId = undefined
    follow.nextBlockIndex = 0
    this.pushEvent(follow, 'step/start', { turn: follow.turn, step: follow.step })
  }

  ensureStreamBlock(
    follow: FollowState,
    key: string,
    itemId: string,
    kind: 'text' | 'reasoning',
  ): StreamedBlock {
    const current = follow.streamedBlocks.get(key)
    if (current !== undefined) return current
    this.prepareAssistantStep(follow, itemId)
    const block = { itemId, index: follow.nextBlockIndex++, kind, text: '' }
    follow.streamedBlocks.set(key, block)
    follow.streamActive = true
    this.pushAssistantChunk(follow, { type: 'block-start', index: block.index, blockType: kind })
    return block
  }

  appendStreamDelta(
    follow: FollowState,
    key: string,
    itemId: string,
    kind: 'text' | 'reasoning',
    delta: string,
  ): void {
    const block = this.ensureStreamBlock(follow, key, itemId, kind)
    block.text = appendBoundedText(block.text, delta)
    this.pushAssistantChunk(follow, {
      type: kind === 'reasoning' ? 'reasoning-delta' : 'text-delta', index: block.index, text: delta,
    })
  }

  closeItemStreamBlocks(follow: FollowState, itemId: string, fallback?: string): void {
    const matches = [...follow.streamedBlocks].filter(([, block]) => block.itemId === itemId)
    for (const [key, block] of matches) {
      const text = block.text || fallback || ''
      this.pushAssistantChunk(follow, {
        type: 'block-end', index: block.index, block: { type: block.kind, text },
      })
      follow.streamedBlocks.delete(key)
    }
  }

  closeAllStreamBlocks(follow: FollowState): void {
    for (const block of follow.streamedBlocks.values()) {
      this.pushAssistantChunk(follow, {
        type: 'block-end', index: block.index, block: { type: block.kind, text: block.text },
      })
    }
    follow.streamedBlocks.clear()
  }

  finishStream(follow: FollowState): void {
    this.pushAssistantChunk(follow, { type: 'finish', reason: { kind: 'stop' } })
    follow.streamActive = false
  }

  pushAssistantChunk(follow: FollowState, chunk: JsonRecord): void {
    if (follow.sessionGeneration !== 'v3') {
      this.pushEvent(follow, 'assistant/chunk', { turn: follow.turn, step: follow.step, chunk })
      return
    }
    let attempt = follow.assistantAttempt
    if (attempt === undefined) {
      attempt = {
        attemptId: `codex-attempt:${follow.activeTurnId ?? follow.turn}:${follow.nextSeq}`,
        startedAfterSeq: follow.nextSeq - 1,
        nextIndex: 0,
        stream: [],
      }
      follow.assistantAttempt = attempt
      follow.assistantStreamRevision += 1
      follow.queue.push({
        type: 'assistant-stream',
        frame: {
          type: 'start',
          attemptId: attempt.attemptId,
          revision: follow.assistantStreamRevision,
          startedAfterSeq: attempt.startedAfterSeq,
          turn: follow.turn,
          step: follow.step,
        },
      })
    }
    const time = Date.now()
    const index = attempt.nextIndex++
    attempt.stream.push({ time, chunk })
    follow.assistantStreamRevision += 1
    follow.queue.push({
      type: 'assistant-stream',
      frame: {
        type: 'chunk',
        attemptId: attempt.attemptId,
        revision: follow.assistantStreamRevision,
        index,
        time,
        chunk,
      },
    })
  }

  endAssistantAttempt(
    follow: FollowState,
    outcome: { kind: 'abandoned' } | { kind: 'committed'; eventType: 'assistant/message'; seq: number },
  ): void {
    const attempt = follow.assistantAttempt
    if (attempt === undefined) return
    follow.assistantAttempt = undefined
    follow.assistantStreamRevision += 1
    if (follow.sessionGeneration === 'v3') {
      follow.queue.push({
        type: 'assistant-stream',
        frame: {
          type: 'end',
          attemptId: attempt.attemptId,
          revision: follow.assistantStreamRevision,
          index: attempt.nextIndex,
          outcome,
        },
      })
    }
  }

  ensureToolStarted(follow: FollowState, item: JsonRecord): void {
    const itemId = string(item.id)
    if (itemId === undefined) return
    if (!follow.startedItems.has(itemId)) follow.startedItems.add(itemId)
    if (follow.liveItems.get(itemId) !== item) follow.liveItems.set(itemId, item)
    const call = itemEvents(
      item,
      follow.turn,
      follow.step,
      follow.requestId,
      this.context.modelSelection(follow.sessionId),
      follow.sessionId,
    ).find(event => event.type === 'tool/call')
    if (call !== undefined && !follow.liveToolResultSeq.has(`${itemId}:call`)) {
      this.pushEvent(follow, call.type, call.data, call.view)
      follow.liveToolResultSeq.set(`${itemId}:call`, -1)
    }
  }

  emitToolResult(follow: FollowState, item: JsonRecord, resultText: string): void {
    const itemId = string(item.id)
    if (itemId === undefined) return
    const result = toolResultEvent(item, follow.turn, follow.step, itemId, resultText)
    this.pushToolResult(follow, itemId, result)
  }

  pushToolResult(follow: FollowState, itemId: string, event: ProjectedNativeEvent): void {
    const previous = follow.liveToolResultSeq.get(itemId)
    const projected = previous === undefined ? event : toolResultContentReplacement(event)
    const seq = this.pushEvent(
      follow,
      projected.type,
      projected.data,
      projected.view,
      previous === undefined ? undefined : { replaceSeq: previous },
    )
    follow.liveToolResultSeq.set(itemId, seq)
  }

  resetLiveTurn(follow: FollowState): void {
    follow.step = 1
    follow.stepMessageId = undefined
    follow.startedItems.clear()
    follow.completedItems.clear()
    follow.streamedBlocks.clear()
    follow.nextBlockIndex = 0
    follow.streamActive = false
    follow.assistantAttempt = undefined
    follow.liveItems.clear()
    follow.liveToolOutput.clear()
    follow.liveToolResultSeq.clear()
    follow.pendingToolImages = []
  }

  private invalidateReleasedPermission(follow: FollowState): void {
    // Unsubscribing can unload the Thread without changing its catalog timestamp.
    if (this.context.permissionSelection(follow.sessionId) !== undefined) {
      this.context.invalidateThreadHistory?.(follow.threadId)
    }
  }

  closeFollowAfterRemoteStreamClosed(follow: FollowState): void {
    this.invalidateReleasedPermission(follow)
    this.context.follows.delete(follow)
    follow.queue.close()
    this.context.emitRemoteEvent('api-session/status', [follow.sessionId, false])
  }
}
