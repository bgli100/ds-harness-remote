import { randomUUID } from 'node:crypto'
import { z } from 'zod'
import { parseCodexTokenUsage, projectCodexModel } from '@ds-harness-remote/client-core'
import type { AgentAcpFrameData, AgentAcpStreamClosedData, CodexAppFrameData, CodexAppStreamClosedData } from '@ds-harness-remote/protocol'
import type { AcpPeerBridge } from '../acp/peer-bridge.js'
import { acpBackendLabel } from '../acp/virtual-catalog.js'
import { extractText, piPromptOutcome } from '../acp/virtual-contract.js'
import type { CodexPeerBridge } from '../codex/peer-bridge.js'
import type { SafeLogger } from '../logging.js'
import { array, record, string, type JsonRecord } from '../virtual-harness-core.js'
import { codexReasoningEffort, codexThreadGoal } from '../codex/method-policy.js'
import { loadModelDirectory, type CodexModelDirectory } from '../codex/virtual-catalog.js'
import { formatCodexWeeklyQuota } from '../codex/weekly-quota.js'
import { codexHistoryPages } from '../codex/thread-pages.js'
import { CODEX_HISTORY_PAGE_MAX_MESSAGES } from '../codex/virtual-values.js'
import { isCodexNativeHistoryPage, isToolItemType, itemEvents } from '../codex/virtual-history.js'
import { goCodexEvent, maxGoImageBytes } from './codex-events.js'
import { codexImageDimensions, promptDigest } from '../codex/codex-image-codec.js'
import { goFileChunkBytes, GoFileUploads } from './codex-upload.js'
import { codexPromptInput } from '../codex/virtual-contract.js'
import { goAcpHistory, goCodexHistory } from './history.js'
import { HiveFeeds, hiveId, nodeName } from './feed.js'
import { createDsh, dshWorkspaces, DshSession, type DshCarrier } from './dsh.js'
import { acceptsMode, acpModeCatalog, bypass, goOptions, isOrdinaryToolPermission, codexOptions, confirmedCodexMode, directMode, type DirectMode, type ModeOption } from './modes.js'
import { Room, agentId, maxRoomMembers, roomRequests, type Guest } from './room.js'
import { GuestRooms, guestWorkspace, type VisitingSeat } from './guest.js'
import type { HiveChange } from './settings.js'

const maxDirectSessions = 8
const maxGoCodexHistoryPages = 5
const archivedCodexPrefix = 'archived:'
const hiveKey = z.string().min(1).max(256)
// ACP native ids can occupy all 256 characters before Go adds the backend.
const hiveSessionKey = z.union([hiveKey, z.string().max(293).regex(/^(claude|acp:[a-zA-Z0-9_-]{1,32})\/.{1,256}$/)])
const hiveFolder = z.string().min(1).max(4096)
const goImageEncodedLimit = Math.ceil(maxGoImageBytes / 3) * 4
const goLiveImageCacheLimit = 8 * goImageEncodedLimit
const goImageMediaTypes = ['image/png', 'image/jpeg', 'image/webp', 'image/gif'] as const
const goInput = z.object({
  text: z.string().max(64 * 1024),
  clientMessageId: hiveKey,
  images: z.array(z.object({
    mediaType: z.enum(goImageMediaTypes), base64: z.string().min(1).max(goImageEncodedLimit),
    name: z.string().max(512).optional(),
  }).strict()).max(4).optional(),
}).strict().refine(value => value.text.length > 0 || !!value.images?.length)
const lang = z.string().max(32).optional()
// Go echoes the option id from permission.request. Older clients send only
// the kind. Never pass a client-supplied option id to an ACP process.
const onceDecision = z.discriminatedUnion('kind', [
  z.object({ kind: z.literal('allow-once'), optionId: z.literal('allow-once').optional() }).strict(),
  z.object({ kind: z.literal('reject'), optionId: z.literal('reject').optional(), message: z.string().max(1024).optional() }).strict(),
])
const hiveRequest = z.discriminatedUnion('op', [
  ...roomRequests,
  // Go sends discovery hints. Remote only lists ready backends and never scans PATH or WSL.
  z.object({ op: z.literal('list'), only: z.array(hiveKey).max(64).optional(), lang, refresh: z.boolean().optional(),
    mode: z.enum(['fast', 'full']).optional(), wsl: z.boolean().optional() }).strict(),
  z.object({ op: z.literal('sessions'), backend: agentId, lang, cwd: hiveFolder.optional() }).strict(),
  z.object({ op: z.literal('preview'), backend: agentId, sessionId: hiveKey, cwd: hiveFolder.optional(),
    limit: z.number().int().positive().optional() }).strict(),
  z.object({ op: z.literal('frames'), node: nodeName, frames: z.unknown() }).strict(),
  z.object({ op: z.literal('open'), backend: agentId, lang, mode: directMode.optional(), feed: z.literal(true), target: z.discriminatedUnion('kind', [
    z.object({ kind: z.literal('create'), cwd: hiveFolder.optional() }).strict(),
    z.object({ kind: z.literal('resume'), sessionId: hiveKey, cwd: hiveFolder.optional() }).strict(),
  ]) }).strict(),
  z.object({ op: z.literal('mode'), key: hiveSessionKey, mode: directMode }).strict(),
  z.object({ op: z.literal('model'), key: hiveSessionKey, model: z.string().min(1).max(128) }).strict(),
  z.object({ op: z.literal('effort'), key: hiveSessionKey, effort: codexReasoningEffort.nullable() }).strict(),
  z.object({ op: z.literal('context'), key: hiveSessionKey, detail: z.literal('full').optional() }).strict(),
  z.object({ op: z.literal('account'), key: hiveSessionKey }).strict(),
  z.object({ op: z.literal('attach'), key: hiveSessionKey, feed: z.literal(true) }).strict(),
  z.object({ op: z.literal('close'), key: hiveSessionKey }).strict(),
  z.object({ op: z.literal('submit'), key: hiveSessionKey, placement: z.enum(['turn', 'steer', 'followup']).optional(),
    input: goInput }).strict(),
  z.object({ op: z.literal('put-file'), key: hiveSessionKey, name: z.string().min(1).max(255),
    data: z.string().max(Math.ceil(goFileChunkBytes / 3) * 4), upload: z.string().uuid().optional(),
    more: z.literal(true).optional() }).strict(),
  z.object({ op: z.literal('cancel'), key: hiveSessionKey, target: z.object({ instanceId: hiveKey, turnToken: z.number().int() }).strict().optional() }).strict(),
  z.object({ op: z.literal('ask-answer'), key: hiveSessionKey, ask: hiveKey, option: z.enum(['allow-once', 'reject']),
    text: z.string().max(1024).optional() }).strict(),
  z.object({ op: z.literal('permission'), key: hiveSessionKey, requestId: hiveKey, decision: onceDecision }).strict(),
])
const hiveEnvelope = z.object({ args: z.object({ request: hiveRequest }).strict() }).strict()
const hiveImage = z.object({ args: z.object({ request: z.object({
  key: hiveSessionKey, id: hiveKey,
}).strict() }).strict() }).strict()
const hiveSubscription = z.object({
  args: z.object({
    request: z.object({
      node: nodeName,
      hiveOnly: z.boolean().optional(),
    }).strict(),
  }).strict(),
}).strict()
type Peer = Pick<CodexPeerBridge, 'call' | 'openStream' | 'closeStream' | 'respond'>
type AcpPeer = Pick<AcpPeerBridge, 'hasStreamFor' | 'call' | 'callHive' | 'openStream' | 'closeStream' | 'respond'>
interface Agent { id: string; label: string; acp?: string }

// Never echo a peer-supplied operation, unknown key, map index or Zod message.
// Only the schema's own field names and fixed classifications may leave here.
function rejectedRequest(payload: unknown, issue: z.core.$ZodIssue, logger?: SafeLogger) {
  const request = record(record(record(payload).args).request)
  const schema = hiveRequest.options.find(option => option.shape.op.value === request.op)
  const operation = schema?.shape.op.value ?? 'unknown'
  const field = Object.keys(schema?.shape ?? {}).find(key => key === issue.path[2]) ?? 'request'
  const reason = issue.code
  let hint = 'Unsupported Agent operation or arguments.'
  if (field === 'decision' || (operation === 'ask-answer' && field === 'option')) {
    hint = 'This Host supports Allow once or Reject. Answer each pending request separately.'
  } else if (field === 'mode' || field === 'modes') {
    const member = field === 'modes' && Array.isArray(request.agents) ? request.agents.indexOf(issue.path[3]) : -1
    hint = (member >= 0 ? `Member #${member + 1}: ` : '') + 'Choose a supported permission mode. Use Default for ACP or DSH and Auto for Codex.'
  } else if ((field === 'agents' || field === 'first') && reason === 'too_big') {
    hint = `Select at most ${issue.maximum} members.`
  } else if (field === 'text' && reason === 'too_big') {
    hint = `Shorten the room message to ${issue.maximum} characters or fewer.`
  } else if (field === 'cwd' || field === 'folders') {
    hint = 'Select an existing workspace on the host.'
  } else if (field === 'placement') {
    hint = 'Wait for the current turn to finish before sending another message.'
  } else if (field === 'feed') {
    hint = 'Reconnect to Hive in DSH Go before opening this session.'
  } else if (issue.code === 'unrecognized_keys' && (
    (operation === 'room-say' && issue.keys.includes('files')) || (operation === 'submit' && issue.keys.includes('images'))
  )) {
    hint = 'Only text messages are supported here.'
  }
  if (operation !== 'unknown') logger?.warn('hive request rejected', { operation, field, reason })
  return { ok: false as const, error: { code: 'unsupported', message: `${hint} [${operation}.${field}/${reason}]` } }
}

// Codex thread/list uses Unix seconds. Go reads session summaries as epoch
// milliseconds. Preserve timestamps already supplied in milliseconds.
function goCodexUpdatedAt(value: unknown): number | undefined {
  if (typeof value !== 'number' || !Number.isFinite(value) || value < 0 || value > 8.64e15) return undefined
  return Math.trunc(value < 1e11 ? value * 1000 : value)
}

function goCodexTitle(thread: JsonRecord): string | undefined {
  const title = string(thread.name)?.trim() || string(thread.preview)?.trim()
  return title ? title.slice(0, 256) : undefined
}

class ModeUnavailable extends Error {}
class ModeBusy extends Error {}
class RoomLimit extends Error {}
class NotLive extends Error {}

class Session {
  readonly key: string
  readonly instanceId: string
  private answer = ''
  readonly streamId = randomUUID()
  readonly approvals = new Map<string, {
    id: string; kind: 'permission'; title: string; text?: string
    options: { id: string; kind: string; label: string }[]
  }>()
  readonly submitted = new Set<string>()
  readonly pendingUserPrompts = new Map<string, string>()
  readonly seenUserItems = new Set<string>()
  readonly queued = new Map<string, z.infer<typeof goInput>>()
  readonly liveImages = new Map<string, string>()
  private liveImageBytes = 0
  readonly toolCalls = new Set<string>()
  context?: { used: number; max: number }
  tokenUsage?: Record<string, number>
  readonly feed: string
  nativeMode?: DirectMode
  lastConfirmedMode?: DirectMode
  syntheticBypass = false
  bypassGeneration = 0
  settling?: Promise<void>
  dshApproval?: Promise<boolean>
  get mode(): DirectMode | undefined {
    return this.syntheticBypass ? bypass : this.nativeMode ?? (this.agent.acp && !this.options.length ? 'default' : undefined)
  }
  readonly eligible = new Set<string>()
  readonly consumed = new Map<string, string | null>()
  options: ModeOption[] = []
  models?: CodexModelDirectory['models']
  title?: string
  needsResume = false
  currentModel?: string
  currentEffort?: string
  selectedModel?: string
  selectedEffort?: string | null
  modeChange: 'idle' | 'pending' | 'unconfirmed' = 'idle'
  deferredMode?: DirectMode
  native?: DshSession
  room?: Room
  visitor?: VisitingSeat
  seat?: string
  turn = 0
  seq = 0
  busy = false
  turnId?: string
  attempt?: string

  constructor(readonly feeds: HiveFeeds, readonly sessionId: string, readonly cwd: string, readonly agent: Agent) {
    // Go addresses a saved conversation by backend/sessionId. Keep each
    // live incarnation distinct for feed subscriptions and cancellation.
    this.key = hiveSessionKey.parse(agent.id + '/' + sessionId)
    this.instanceId = agent.id === 'dsh' ? this.key : agent.id + '/' + hiveId()
    this.feed = feeds.id + '/s/' + (agent.id === 'dsh' ? this.instanceId : randomUUID())
  }

  get canBypass() {
    // An adapter without a native picker has a local 'default' to return to.
    // Otherwise bypass must always have a confirmed mode to restore mid-turn.
    return this.agent.id === 'dsh' || (!!this.agent.acp && (!this.options.length || this.nativeMode !== undefined))
  }

  private get modeOptions() {
    return this.canBypass ? goOptions(this.options) : this.options
  }

  get settingsModes() {
    if (this.modeChange === 'pending') return []
    return this.modeOptions.filter(({ id }) => {
      if (id === bypass) return this.modeChange === 'idle'
      if (this.syntheticBypass && id === (this.nativeMode ?? 'default')) return true
      return !this.busy && !this.approvals.size
    })
  }

  get model() { return this.selectedModel ?? this.currentModel }

  get reasoning() {
    const reasoning = this.models?.get(this.model ?? '')?.reasoning
    const levels = reasoning?.efforts
      .filter(({ id }) => codexReasoningEffort.safeParse(id).success)
      .map(({ id, name, description }) => ({ id, label: name, description })) ?? []
    const current = (this.selectedEffort === undefined ? this.currentEffort : this.selectedEffort) ?? null
    const defaultEffort = levels.find(({ id }) => id === reasoning?.defaultEffort)?.id
    return { current: levels.some(({ id }) => id === current) ? current : null, levels, defaultEffort }
  }

  attachment() {
    if (this.agent.id !== 'dsh') this.feeds.allowAttachment(this.feed)
    return this.view()
  }

  view() {
    const options = this.modeOptions
    const { current, levels } = this.reasoning
    const mode = this.mode
    return { key: this.key, sessionId: this.sessionId, backendId: this.agent.id, cwd: this.cwd, feed: this.feed,
      instanceId: this.instanceId, title: this.title, model: this.model, status: this.busy ? 'running' : 'idle',
      activeTurn: this.busy ? { turnToken: this.turn } : null,
      capabilities: {
        ...(this.agent.id === 'codex' ? { permissions: true, account: true, context: true,
          images: { mediaTypes: goImageMediaTypes, maxImageBytes: maxGoImageBytes, maxMessageImageBytes: maxGoImageBytes,
            maxImagesPerMessage: 4, maxImageDimension: 2048, maxImagePixels: 2048 ** 2 } } : {}),
        ...(options.length ? { modes: { current: mode ?? this.lastConfirmedMode, options,
          ...(mode === undefined && this.lastConfirmedMode !== undefined ? { lastConfirmed: this.lastConfirmedMode } : {}),
        }, syntheticBypass: this.syntheticBypass } : {}),
        ...(this.models ? { models: { current: this.model,
          options: Array.from(this.models.values(), ({ id, name, description }) => ({ id, label: name, description })) } } : {}),
        ...(levels.length ? { effort: { current, levels } } : {}),
      } }
  }

  emit(type: string, body: JsonRecord = {}) {
    this.feeds.append(this.feed, { type, time: Date.now(), seq: ++this.seq, turn: this.turn, ...body })
  }

  userMessage({ clientMessageId: id, text, images = [] }: z.infer<typeof goInput>) {
    const references = images.map(({ mediaType, base64, name }) => {
      const id = 'go-image:' + randomUUID()
      this.rememberImage(id, base64)
      return { id, mediaType, name, ...(codexImageDimensions(mediaType, base64) ?? { width: 1, height: 1 }) }
    })
    this.emit('user.message', { id, anchor: id, text, source: 'user', blocks: [],
      ...(references.length ? { images: references } : {}) })
  }

  private rememberImage(id: string, base64: string) {
    if (base64.length > goImageEncodedLimit || this.liveImages.has(id)) return
    this.liveImages.set(id, base64)
    this.liveImageBytes += base64.length
    // The feed keeps small references. Serve freshly submitted bytes before
    // Codex history can supply the attachment, within a per-session budget.
    for (const [id, base64] of this.liveImages) {
      if (this.liveImageBytes <= goLiveImageCacheLimit) break
      this.liveImages.delete(id)
      this.liveImageBytes -= base64.length
    }
  }

  private nativeUserMessage(item: JsonRecord) {
    const id = string(item.id)
    if (!id || this.room || this.visitor || this.seenUserItems.has(id)) return
    if (this.seenUserItems.size >= 1024) this.seenUserItems.delete(this.seenUserItems.values().next().value!)
    this.seenUserItems.add(id)
    if (this.pendingUserPrompts.size) {
      const digest = promptDigest(item.content ?? item.input ?? item.text)
      for (const [requestId, pending] of this.pendingUserPrompts) {
        if (pending !== digest) continue
        this.pendingUserPrompts.delete(requestId)
        return
      }
    }
    const [event] = itemEvents(item, this.turn, 1, undefined, undefined, 'codex:' + this.sessionId)
    const projected = event && goCodexEvent(event)
    if (!projected) return
    for (const block of array(record(event.data).content).map(record)) {
      const attachmentId = string(record(block.attachment).attachmentId)
      const data = string(block.data)
      if (attachmentId && data) this.rememberImage(attachmentId, data)
    }
    const { type, ...body } = projected
    this.emit(String(type), body)
  }

  state() { this.feeds.append(this.feed, { type: 'host.state', ...this.view() }, 'state') }

  queueState(claimed: string[] = [], dropped: string[] = []) {
    this.emit('pending.changed', {
      items: Array.from(this.queued.values(), ({ clientMessageId: id, text }) => ({ id, text, placement: 'followup' })),
      claimed, dropped,
    })
  }

  finish(kind: string) {
    this.room?.ended(this, kind === 'completed')
    this.visitor?.ended(kind === 'completed')
    this.answer = ''
    this.busy = false
    this.turnId = this.attempt = undefined
    for (const requestId of this.approvals.keys()) this.emit('permission.settled', { requestId, outcome: 'cancelled' })
    this.approvals.clear()
    this.eligible.clear()
    this.toolCalls.clear()
    this.pendingUserPrompts.clear()
    if (kind !== 'completed' && this.queued.size) {
      this.queueState([], [...this.queued.keys()])
      this.queued.clear()
    }
    this.emit('turn.end', { reason: { kind } })
    this.state()
  }

  acpFrame(method: string, params: JsonRecord) {
    if (method === 'session/request_permission') {
      const tool = record(params.toolCall)
      const handle = params.requestHandle
      if (typeof handle !== 'string' || !handle || this.approvals.has(handle) || this.consumed.has(handle) ||
        (params.sessionId !== undefined && params.sessionId !== this.sessionId)) return
      if (this.busy && isOrdinaryToolPermission(params)) this.eligible.add(handle)
      this.permission(handle, tool.title, tool.toolCallId, tool.kind, params.options)
      return
    }
    if (method !== 'session/update') return
    const update = record(params.update ?? params)
    const kind = update.sessionUpdate ?? update.type
    if (kind === 'current_mode_update') {
      this.nativeMode = this.options.find(option => option.id === update.currentModeId)?.id
      this.state()
      return
    }
    if (!this.busy) return
    if (kind === 'agent_message_chunk' || kind === 'agent_message') {
      const delta = extractText(update)
      if (!delta) return
      this.answer = (this.answer + delta).slice(-128 * 1024)
      this.delta(String(this.turn), delta)
    } else if (kind === 'prompt_completed' || kind === 'prompt_failed') {
      if (this.answer) this.message(String(this.turn), this.answer)
      const outcome = piPromptOutcome(kind, update)
      this.finish(outcome.kind === 'completed' ? 'completed' : outcome.kind === 'aborted' ? 'cancelled' : 'failed')
    }
  }

  private permission(handle: unknown, title: unknown, callId: unknown, toolName: unknown, upstream?: unknown) {
    if (typeof handle !== 'string' || !handle || this.approvals.has(handle)) return
    const options = [
      { id: 'allow-once', kind: 'allow-once', label: 'Allow once' },
      { id: 'reject', kind: 'reject', label: 'Reject' },
    ].filter(({ kind }) => upstream === undefined || array(upstream).filter(option =>
      record(option).kind === (kind === 'allow-once' ? 'allow_once' : 'reject_once')).length === 1)
    const description = string(title)?.slice(0, 4000)
    this.approvals.set(handle, {
      id: hiveId(), kind: 'permission', title: string(toolName) ?? 'tool', text: description, options,
    })
    this.emit('permission.request', { request: { requestId: handle, toolName: string(toolName) ?? 'tool',
      callId, title: description, description, options } })
  }

  private delta(attemptId: string, text: string, kind = 'text') {
    if (this.attempt !== attemptId) {
      this.attempt = attemptId
      this.emit('assistant.attempt.start', { attemptId, step: 1 })
    }
    this.emit('assistant.delta', { attemptId, index: 0, delta: { kind, text } })
  }

  message(attemptId: string, text: string) {
    this.room?.answer(this, text)
    if (this.visitor?.pending) this.visitor.answer = text.slice(0, 32768)
    this.emit('assistant.message', { canonical: true, attemptId, anchor: attemptId, blocks: [{ type: 'text', text }] })
  }

  goal(value: unknown) {
    const goal = codexThreadGoal.safeParse(value)
    if (!goal.success) return
    const { objective, status: phase, tokenBudget, tokensUsed, timeUsedSeconds } = goal.data
    this.emit('goal.change', { goal: { objective, phase, budget: { tokenBudget, tokensUsed, timeUsedSeconds } } })
  }

  frame(method: string, params: JsonRecord) {
    const turn = record(params.turn)
    const turnId = string(params.turnId) ?? string(turn.id)
    if (turnId && this.turnId && turnId !== this.turnId) return
    if (method === 'thread/name/updated') {
      this.title = goCodexTitle({ name: params.threadName ?? params.name, preview: this.title })
      this.emit('session.title', { title: this.title })
      this.state()
    } else if (method === 'thread/settings/updated') {
      this.nativeMode = confirmedCodexMode(params)
      this.lastConfirmedMode = undefined
      const effective = projectCodexModel(params)
      this.currentModel = effective.model ?? this.currentModel
      this.currentEffort = effective.reasoningEffort ?? this.currentEffort
      this.state()
    } else if (method === 'turn/started') {
      if (!this.busy) {
        this.busy = true
        this.turn++
        this.emit('turn.start', { origin: 'user' })
        this.state()
      }
      this.turnId = turnId
      const effective = projectCodexModel(turn)
      this.currentModel = effective.model ?? this.currentModel
      this.currentEffort = effective.reasoningEffort ?? this.currentEffort
    } else if (method.endsWith('/requestApproval') && typeof params.requestHandle === 'string') {
      this.permission(params.requestHandle, params.command ?? params.path ?? params.reason, params.itemId, method)
    } else if (method === 'serverRequest/resolved' && typeof params.requestHandle === 'string') {
      if (this.approvals.delete(params.requestHandle)) this.emit('permission.settled', { requestId: params.requestHandle, outcome: 'cancelled' })
    } else if (method === 'item/agentMessage/delta' && typeof params.delta === 'string') {
      this.delta(string(params.itemId) ?? String(this.turn), params.delta)
    } else if (method === 'item/reasoning/summaryTextDelta' || method === 'item/plan/delta') {
      const id = string(params.itemId)
      const delta = string(params.delta)
      if (id && delta) this.delta(id, delta, method === 'item/plan/delta' ? 'text' : 'reasoning')
    } else if (method === 'turn/plan/updated') {
      const items = array(params.plan).map(record).flatMap(item => {
        const content = string(item.step)
        if (!content) return []
        const status = item.status === 'inProgress' ? 'in_progress'
          : item.status === 'completed' ? 'completed' : 'pending'
        return [{ content, status }]
      })
      this.emit('todo.write', { items })
    } else if (method === 'thread/tokenUsage/updated') {
      const usage = parseCodexTokenUsage(params)
      if (!usage) return
      if (usage.contextPressure) {
        this.context = { used: usage.contextPressure.used, max: usage.contextPressure.size }
        this.emit('context.usage', this.context)
      }
      const nativeUsage = record(params.tokenUsage ?? params.token_usage)
      const previous = this.tokenUsage
      const last = !previous ? parseCodexTokenUsage({
        tokenUsage: { total: nativeUsage.last ?? nativeUsage.last_token_usage },
      })?.tokenUsage : undefined
      const delta = (name: string) => previous ? Math.max(0, (usage.tokenUsage[name] ?? 0) - (previous[name] ?? 0)) : last?.[name] ?? 0
      const tokens = { input: delta('uncachedInputTokens'), output: delta('outputTokens'),
        cacheRead: delta('cacheReadTokens'), cacheWrite: delta('cacheWriteTokens') }
      this.tokenUsage = usage.tokenUsage
      if (this.busy && Object.values(tokens).some(count => count > 0)) this.emit('usage', { usage: tokens, model: this.model })
    } else if (method === 'item/commandExecution/outputDelta' || method === 'item/fileChange/outputDelta'
      || method === 'item/mcpToolCall/progress') {
      const callId = string(params.itemId)
      const text = string(params.delta) ?? string(params.message)
      if (callId && text) this.emit('tool.output', { callId, text: text.slice(-8192) })
    } else if (method === 'item/started' || method === 'item/completed') {
      const item = record(params.item)
      const type = string(item.type)
      const id = string(item.id)
      if (type === 'userMessage' && method === 'item/completed') {
        this.nativeUserMessage(item)
      } else if (type === 'agentMessage' && method === 'item/completed' && typeof item.text === 'string' && (this.room || this.visitor)) {
        this.message(id ?? this.attempt ?? String(this.turn), item.text)
      } else if (type === 'agentMessage' || type === 'reasoning' || type === 'plan' || isToolItemType(type)) {
        const safeItem = type === 'reasoning' ? { type, id, summary: item.summary } : item
        for (const event of itemEvents(safeItem, this.turn, 1, undefined,
          this.model ? { provider: 'codex', model: this.model } : undefined, 'codex:' + this.sessionId)) {
          const projected = goCodexEvent(event)
          if (!projected) continue
          if (projected.type === 'tool.call' && id) {
            if (this.toolCalls.has(id)) continue
            this.toolCalls.add(id)
          } else if (method === 'item/started') continue
          const { type: eventType, ...body } = projected
          this.emit(String(eventType), body)
        }
      }
    } else if (method === 'thread/goal/cleared') {
      this.emit('goal.change', { operation: 'clear' })
    } else if (method === 'thread/goal/updated') {
      this.goal(params.goal)
    } else if (method === 'turn/completed' && this.busy) {
      for (const item of array(turn.items).map(record)) if (item.type === 'userMessage') this.nativeUserMessage(item)
      this.finish(turn.status === 'completed' ? 'completed' : turn.status === 'interrupted' ? 'cancelled' : 'failed')
    }
  }
}

// All seats use this authenticated connection's own Gateway or backend peers.
export class HiveHost {
  private readonly feeds: HiveFeeds
  private readonly guests: GuestRooms
  private readonly deletedRooms = new Set<string>()
  private readonly changingRooms = new Set<string>()
  private readonly rooms = new Map<string, Room>()
  private readonly sessions = new Map<string, Session>()
  private readonly streams = new Map<string, Session>()
  private readonly lifetime = new AbortController()
  private readonly files = new GoFileUploads()
  private opening = false
  private closed = false
  constructor(
    private readonly peer: Peer,
    private readonly available: () => boolean,
    private readonly acp?: AcpPeer,
    private readonly backends: () => string[] = () => [],
    private readonly dsh?: DshCarrier,
    private readonly codexRoots: () => Promise<string[]> = async () => [],
    private readonly uploadCodexFile?: (threadId: string, name: string, bytes: Uint8Array,
      signal: AbortSignal, assertCurrent: () => void) => Promise<{ path: string }>,
  ) {
    this.feeds = new HiveFeeds(
      (room, host) => this.rooms.get(room)?.invited(host) ?? this.guests.follows(room, host),
      (room, host, body) => {
        const local = this.rooms.get(room)
        if (local) local.receive(host, body)
        else this.guests.receive(room, host, body)
      },
      (room, host, joined, deleted) => {
        if (!this.rooms.has(room)) this.guests.index(room, host, joined, deleted)
      },
      host => this.guests.disconnected(host),
    )
    this.guests = new GuestRooms(this.feeds, (seat, text) => this.visit(seat, text))
  }

  private async guestRoots(agent: Agent) {
    if (agent.id === 'codex') return this.codexRoots()
    const rows = agent.acp
      ? array(await this.acp!.call({ method: 'dsh/workspaceList', params: { backend: agent.acp } })).map(record)
      : await dshWorkspaces(this.dsh!, this.lifetime.signal)
    return rows.flatMap(row => string(row.path) ?? [])
  }

  private async visit(seat: VisitingSeat, text: string) {
    let session = Array.from(this.sessions.values()).find(s => s.visitor === seat)
    if (!session) {
      if (this.occupied() >= maxRoomMembers) throw new RoomLimit()
      const pending = seat.pending
      const agent = this.agent(seat.agent)
      const cwd = guestWorkspace(await this.guestRoots(agent), seat.cwd)
      if (pending !== seat.pending || this.closed) return
      const created = await this.open(agent, { kind: 'create', cwd }, undefined, true)
      if (pending !== seat.pending || this.closed || !this.streams.has(created.streamId) || created.cwd !== cwd ||
        created.mode === 'full-access' || created.syntheticBypass || this.occupied() >= maxRoomMembers) {
        await this.releaseMember(created)
        throw new Error('seat-unavailable')
      }
      created.visitor = seat
      created.seat = seat.id
      seat.release = () => { void this.releaseMember(created) }
      this.sessions.set(created.key, created)
      session = created
    }
    if (session.mode === 'full-access' || session.syntheticBypass) throw new ModeUnavailable()
    const result = await this.dispatch({ op: 'submit', key: session.key, input: { text, clientMessageId: randomUUID() } }, seat)
    if (!record(result).accepted) throw new Error('not-accepted')
  }

  private occupied() {
    return Array.from(this.sessions.values()).filter(s => s.room || s.visitor).length
  }

  settingsRooms() {
    return Array.from(this.rooms.values(), room => room.settingsView())
  }

  applySettingsChange(target: HiveChange): Promise<unknown> | undefined {
    const room = this.rooms.get(target.room)
    if (!room?.matches(target)) return
    if (target.kind === 'mode') {
      const member = room.settingsView().members.find(item => item.seat === target.seat)
      const option = member?.options.find(item => item.id === target.mode)
      if (!option || (member?.mode ?? null) !== target.previous) return
      return this.dispatch({ op: 'room-seat-mode', room: target.room, seat: target.seat, mode: option.id })
    }
    return this.dispatch(target.kind === 'room'
      ? { op: 'room-delete', room: target.room }
      : { op: 'room-seat-remove', room: target.room, seat: target.seat })
  }

  private agents(): Agent[] {
    const agents: Agent[] = this.available() ? [{ id: 'codex', label: 'Codex' }] : []
    if (this.dsh) agents.unshift({ id: 'dsh', label: 'DSH' })
    if (this.acp) for (const acp of this.backends()) {
      agents.push({ id: acp === 'claude' ? acp : 'acp:' + acp, label: acpBackendLabel(acp), acp })
    }
    return agents
  }

  private agent(id: string) {
    const agent = this.agents().find(a => a.id === id)
    if (!agent) throw new Error('unavailable')
    return agent
  }

  async consumeDshApproval(clientId: string, frame: JsonRecord, signal: AbortSignal): Promise<boolean> {
    if (this.closed || frame.type !== 'waterfall' || frame.event !== 'approval/request' || typeof frame.agentId !== 'string') return false
    const session = this.sessions.get('dsh/' + frame.agentId)
    if (!session?.native || !session.syntheticBypass || !session.busy) return false
    const generation = session.bypassGeneration
    const previous = session.dshApproval
    const approval = this.resolveDshApproval(session, generation, previous, clientId, frame, signal)
    session.dshApproval = approval
    try { return await approval } finally {
      if (session.dshApproval === approval) session.dshApproval = undefined
    }
  }

  private async resolveDshApproval(session: Session, generation: number, previous: Promise<boolean> | undefined,
    clientId: string, frame: JsonRecord, signal: AbortSignal) {
    if (previous) await previous
    if (generation !== session.bypassGeneration || !session.syntheticBypass || this.closed) return false
    try {
      return await session.native!.allowOnce(clientId, frame, signal, () =>
        !this.closed && generation === session.bypassGeneration && session.syntheticBypass && this.sessions.get(session.key) === session)
    } catch {
      if (!this.closed && this.sessions.get(session.key) === session && session.syntheticBypass) {
        this.changeBypass(session, false)
        session.room?.recordMode(session)
      }
      return false
    }
  }

  consumeAcp(data: AgentAcpFrameData | AgentAcpStreamClosedData): boolean {
    // ACP uses session-scoped frame ids and the original stream id on close.
    const session = this.streams.get(data.streamId)
    if (!session?.agent.acp) return false
    if ('frame' in data) {
      const pending = session.approvals.size
      const busy = session.busy
      const mode = session.mode
      session.acpFrame(data.frame.method, record(data.frame.params))
      if (session.syntheticBypass && !session.canBypass) {
        this.changeBypass(session, false)
        return true
      }
      if (mode !== session.mode && session.modeChange === 'idle') session.room?.recordMode(session)
      if (session.syntheticBypass && session.eligible.size) void this.settleTools(session)
      if (mode !== session.mode || busy !== session.busy || pending !== session.approvals.size) this.publish()
    } else this.forget(session)
    return true
  }

  private publish() {
    const sessions = Array.from(this.sessions.values(), s => ({
      key: s.key, cwd: s.cwd, mode: s.mode, syntheticBypass: s.syntheticBypass, busy: s.busy, room: s.room?.id ?? s.visitor?.room, seat: s.seat, agent: s.agent.id, label: s.agent.label,
      waiting: s.approvals.size > 0, asks: Array.from(s.approvals.values()),
    }))
    const here = { id: this.feeds.id, name: 'Remote', agents: this.agents() }
    this.feeds.append(this.feeds.id + '/hive', { here: { ...here, sessions } }, 'here', { here: { ...here, sessions: [] } })
  }

  async image(payload: unknown) {
    const { key, id } = hiveImage.parse(payload).args.request
    const session = this.sessions.get(key)
    if (this.closed || session?.agent.id !== 'codex' || session.room || session.visitor) {
      throw new Error('image-unavailable')
    }
    const liveImage = session.liveImages.get(id)
    if (liveImage !== undefined) return { base64: liveImage }
    const image = record(await this.peer.call({ method: 'dsh/sessionAttachment',
      params: { threadId: session.sessionId, attachmentId: id } }))
    const base64 = string(image.data)
    if (this.sessions.get(key) !== session || !base64 || base64.length > 4 * Math.ceil(maxGoImageBytes / 3)) {
      throw new Error('image-unavailable')
    }
    return { base64 }
  }

  watch(payload: unknown, signal: AbortSignal) {
    const { node, hiveOnly } = hiveSubscription.parse(payload).args.request
    const stream = this.feeds.watch(node, signal, { hiveOnly: hiveOnly === true })
    this.publish()
    return stream
  }

  consume(data: CodexAppFrameData | CodexAppStreamClosedData): boolean {
    const session = this.streams.get(data.streamId)
    if (!session || session.native || session.agent.acp) return false
    if ('frame' in data) {
      if (data.frame.method === 'thread/deleted') {
        this.forget(session)
        void this.closeStream(session).catch(() => undefined)
        return true
      }
      const pending = session.approvals.size
      const busy = session.busy
      const mode = session.mode
      session.frame(data.frame.method, record(data.frame.params))
      if (session.mode !== mode || session.busy !== busy || pending !== session.approvals.size) this.publish()
      if (busy && !session.busy && (session.deferredMode !== undefined || session.queued.size)) {
        void this.afterCodexTurn(session)
      }
    } else this.forget(session)
    return true
  }

  private async afterCodexTurn(session: Session) {
    const mode = session.deferredMode
    if (mode !== undefined) {
      session.deferredMode = undefined
      try {
        await this.setMode(session, mode)
        session.emit('mode.changed', { modeId: session.mode, synthetic: session.syntheticBypass })
      } catch {
        if (this.sessions.get(session.key) === session) {
          const dropped = [...session.queued.keys()]
          session.queued.clear()
          if (dropped.length) session.queueState([], dropped)
          session.emit('mode.changed', { modeId: session.mode, synthetic: session.syntheticBypass })
          session.emit('notice', { level: 'warning', text: 'The deferred permission mode could not be confirmed. Select a permission mode again.' })
        }
        return
      }
    }
    if (session.queued.size) await this.sendNextQueued(session)
  }

  private async sendNextQueued(session: Session) {
    const input = session.queued.values().next().value
    if (!input || this.sessions.get(session.key) !== session || this.closed) return
    session.queued.delete(input.clientMessageId)
    session.queueState([input.clientMessageId])
    try {
      await this.dispatch({ op: 'submit', key: session.key, input, placement: 'turn' })
    } catch {
      session.emit('notice', { level: 'warning', text: 'The queued Codex message could not be confirmed.' })
    }
  }

  private forget(session: Session) {
    this.files.forget(session.key)
    session.room?.disconnected(session)
    if (session.visitor) {
      session.visitor.ended(false)
      session.visitor.release = undefined
      session.visitor = undefined
    }
    session.syntheticBypass = false
    session.bypassGeneration++
    if (this.sessions.get(session.key) === session) this.sessions.delete(session.key)
    this.streams.delete(session.streamId)
    if (session.agent.acp && this.streams.get('session:' + session.sessionId) === session) {
      this.streams.delete('session:' + session.sessionId)
    }
    this.feeds.remove(session.feed)
    this.publish()
  }

  private changeBypass(session: Session, enabled: boolean) {
    if (session.syntheticBypass !== enabled) session.bypassGeneration++
    session.syntheticBypass = enabled
    session.emit('mode.changed', { modeId: session.mode, synthetic: enabled })
    session.state()
    this.publish()
  }

  private async settleTools(session: Session) {
    if (session.settling) return session.settling
    const drain = this.drainTools(session)
    session.settling = drain
    try { await drain } finally {
      session.settling = undefined
      if (session.syntheticBypass && session.busy && session.eligible.size && this.sessions.get(session.key) === session) {
        await this.settleTools(session)
      }
    }
  }

  private async drainTools(session: Session) {
    for (const handle of session.eligible) {
      if (!session.syntheticBypass || this.closed || this.sessions.get(session.key) !== session || !session.busy) break
      try {
        await this.answer(session, handle, true, true)
      } catch {
        if (!this.closed && this.sessions.get(session.key) === session && session.syntheticBypass) {
          this.changeBypass(session, false)
          session.room?.recordMode(session)
        }
        break
      }
    }
  }

  // Consume before awaiting the peer. Only a confirmed automatic answer can
  // acknowledge Go's follow-up Allow once without sending another decision.
  private async answer(session: Session, requestHandle: string, allow: boolean, automatic = false) {
    const ask = session.approvals.get(requestHandle)
    if (!ask?.options.some(option => option.id === (allow ? 'allow-once' : 'reject'))) throw new Error('unknown-approval')
    session.approvals.delete(requestHandle)
    session.eligible.delete(requestHandle)
    if (session.agent.acp) {
      // The gateway also consumes handles once. Bound the local deduplication cache.
      if (session.consumed.size >= 2048) session.consumed.delete(session.consumed.keys().next().value!)
      session.consumed.set(requestHandle, null)
    }
    this.publish()
    let outcome = 'cancelled'
    try {
      if (session.agent.acp) await this.acp!.respond({ requestHandle, decision: allow ? 'allow-once' : 'reject-once' })
      else await this.peer.respond({ requestHandle, decision: allow ? 'accept' : 'decline' })
      outcome = allow ? 'allowed' : 'rejected'
      if (automatic && session.consumed.has(requestHandle)) session.consumed.set(requestHandle, ask.id)
    } finally {
      if (!this.closed && this.sessions.get(session.key) === session) {
        session.emit('permission.settled', { requestId: requestHandle, outcome })
      }
    }
  }

  private async setMode(session: Session, mode: DirectMode) {
    if (this.closed || this.streams.get(session.streamId) !== session) throw new Error('closed')
    if (!acceptsMode(session.agent, mode)) throw new ModeUnavailable()
    if (mode === bypass) {
      if (!session.canBypass) throw new ModeUnavailable()
      if (session.modeChange !== 'idle') throw new Error('busy')
      this.changeBypass(session, true)
      await this.settleTools(session)
      if (!session.syntheticBypass || this.closed || this.streams.get(session.streamId) !== session) throw new Error('unconfirmed')
      return
    }
    if (session.syntheticBypass) {
      this.changeBypass(session, false)
      if (session.mode === mode) return
      session.room?.recordMode(session)
    }
    if (!session.options.some(option => option.id === mode)) throw new ModeUnavailable()
    if (session.busy || session.modeChange === 'pending' || session.approvals.size) throw new ModeBusy()
    session.modeChange = 'pending'
    try {
      const sessionId = session.sessionId
      if (session.agent.id === 'codex') {
        const result = await this.peer.call({ method: 'thread/resume', params: {
          threadId: sessionId, permissionPreset: mode === 'full-access' ? 'danger-full-access' : 'workspace-write',
        } })
        if (record(record(result).thread).id !== sessionId || confirmedCodexMode(result) !== mode) throw new Error('mode-unconfirmed')
        session.needsResume = false
      } else if (session.agent.acp) {
        const result = await this.acp!.callHive({ method: 'session/set_mode', params: {
          sessionId, backend: session.agent.acp, modeId: mode,
        } })
        if (record(result).currentModeId !== mode) throw new Error('mode-unconfirmed')
      } else throw new Error('mode-unavailable')
      if (this.closed || this.streams.get(session.streamId) !== session) throw new Error('closed')
      session.nativeMode = mode
      session.lastConfirmedMode = undefined
      session.modeChange = 'idle'
      session.state()
      this.publish()
    } catch (error) {
      // A lost response may leave either policy active. Do not send until
      // the owner selects a mode again and the server confirms it.
      session.modeChange = 'unconfirmed'
      throw error
    }
  }

  private async acpSessions(backend: string, cwd?: string) {
    const path = cwd && cwd !== '~' ? cwd : ''
    const page = record(await this.acp!.call({ method: 'dsh/sessionList', params: {
      backend, path, offset: 0, limit: 100, prewarm: false,
    } }))
    if (this.closed || !Array.isArray(page.items)) throw new Error('unavailable')
    return page.items.flatMap(value => {
      const item = record(value)
      const id = string(item.conversationId)
      const folder = string(item.cwd)
      if (!id || !folder || (path && folder !== path)) return []
      // The ACP gateway already normalizes native dates to Unix milliseconds.
      const updatedAt = [item.updatedAt, item.createdAt].find((date): date is number =>
        typeof date === 'number' && Number.isSafeInteger(date) && date > 0)
      return [{ id, cwd: folder, title: string(item.title), updatedAt }]
    })
  }

  private async acpHistory(backend: string, sessionId: string, cwd?: string, limit = 100) {
    const workspacePath = cwd && cwd !== '~' ? cwd :
      (await this.acpSessions(backend)).find(item => item.id === sessionId)?.cwd
    if (!workspacePath) throw new Error('choose-workspace')
    // The gateway verifies the backend and canonical directory against its own catalog.
    const page = await this.acp!.call({ method: 'dsh/sessionHistory', params: {
      backend, sessionId: backend + ':' + sessionId, workspacePath, maxMessages: Math.min(limit, 200),
    } })
    if (this.closed) throw new Error('closed')
    return goAcpHistory(page, workspacePath)
  }

  private async codexHistory(threadId: string, cwd?: string, limit = 100, maxPages = 1) {
    if (threadId.startsWith(archivedCodexPrefix)) {
      if (process.env.DSH_REMOTE_CODEX_ARCHIVED_PREVIEWS !== '1') throw new Error('unavailable')
      threadId = threadId.slice(archivedCodexPrefix.length)
    }
    const read = async (beforeSeq?: number) => {
      const page = await this.peer.call({ method: 'dsh/sessionHistory', params: {
        threadId, maxMessages: Math.min(limit, CODEX_HISTORY_PAGE_MAX_MESSAGES),
        ...(beforeSeq === undefined ? {} : { beforeSeq }),
      } })
      if (this.closed) throw new Error('closed')
      if (!isCodexNativeHistoryPage(page, 'codex:' + threadId)) throw new Error('history-mismatch')
      return page
    }
    const latest = await read()
    let oldest = latest
    const records = [...latest.records]
    // Go consumes its history through the feed, without a load-older action.
    // Native tool detail can fill a whole page before Go's compact log does.
    for (let count = 1; count < maxPages && oldest.hasMore; count++) {
      const beforeSeq = oldest.records[0]?.event.seq
      if (beforeSeq === undefined || beforeSeq <= 0) break
      const page = await read(beforeSeq)
      if (page.header.cwd !== latest.header.cwd || (page.records.at(-1)?.event.seq ?? beforeSeq) >= beforeSeq) break
      records.unshift(...page.records)
      oldest = page
    }
    return goCodexHistory({ ...latest, records, hasMore: oldest.hasMore }, threadId, cwd)
  }

  private async open(agent: Agent, target: Extract<z.infer<typeof hiveRequest>, { op: 'open' }>['target'],
    mode?: DirectMode, forRoom = false, observe = false) {
    if (mode && !acceptsMode(agent, mode)) throw new ModeUnavailable()
    if (agent.id === 'codex' && target.kind === 'resume' && target.sessionId.startsWith(archivedCodexPrefix)) {
      throw new Error('history-only')
    }
    if (this.closed || this.opening) throw new Error('busy')
    this.opening = true
    try {
      let result: unknown
      let history: ReturnType<typeof goCodexHistory | typeof goAcpHistory> | undefined
      if (target.kind === 'resume') {
        if (agent.id === 'dsh') throw new Error('unsupported')
        for (const s of this.sessions.values()) if (s.agent.id === agent.id && s.sessionId === target.sessionId) {
          if (forRoom) throw new Error('already-live')
          if (target.cwd && target.cwd !== '~' && target.cwd !== s.cwd) throw new Error('workspace-mismatch')
          if (s.visitor || (s.room && mode)) throw new ModeUnavailable()
          if (mode && (s.mode !== mode || s.modeChange !== 'idle')) await this.setMode(s, mode)
          return s
        }
      }
      if (!forRoom && Array.from(this.sessions.values()).filter(s => !s.room && !s.visitor).length >= maxDirectSessions) throw new Error('busy')
      if (target.kind === 'resume') {
        const { sessionId } = target
        if (agent.acp) {
          const page = await this.acpHistory(agent.acp, sessionId, target.cwd)
          if (this.closed || page.running || this.acp!.hasStreamFor(sessionId) ||
            this.streams.has('session:' + sessionId)) throw new Error('busy')
          history = page
          const loaded = record(await this.acp!.call({ method: 'session/load', params: { backend: agent.acp, sessionId } }))
          result = { thread: { id: loaded.sessionId ?? sessionId, cwd: history.cwd } }
        } else {
          history = await this.codexHistory(sessionId, target.cwd, 100, maxGoCodexHistoryPages)
          if (forRoom && history.activeTurnId) throw new Error('busy')
          result = await this.peer.call(observe
            ? { method: 'thread/read', params: { threadId: sessionId, includeTurns: false } }
            : { method: 'thread/resume', params: { threadId: sessionId } })
          if (observe && history.activeTurnId && !history.permissionMode && !confirmedCodexMode(result)) {
            const refreshed = await this.peer.call({ method: 'thread/resume', params: {
              threadId: sessionId, restoreLastConfirmed: true,
            } }).catch(() => undefined)
            if (confirmedCodexMode(refreshed)) result = refreshed
          }
        }
      } else if (agent.id === 'dsh') {
        const created = await createDsh(this.dsh!, target.cwd, this.lifetime.signal)
        result = { thread: { id: created.sessionId, cwd: created.cwd } }
      } else if (agent.acp) {
        let cwd = target.cwd
        if (!cwd || cwd === '~') {
          const roots = array(await this.acp!.call({ method: 'dsh/workspaceList', params: { backend: agent.acp } }))
          if (roots.length !== 1) throw new Error('choose-workspace')
          cwd = hiveFolder.parse(record(roots[0]).path)
        }
        if (this.closed) throw new Error('closed')
        const created = record(await this.acp!.callHive({ method: 'session/new', params: { backend: agent.acp, cwd } }))
        result = { thread: { id: created.sessionId, cwd } }
      } else {
        let cwd = target.cwd
        if (!cwd || cwd === '~') {
          const projects = record(await this.peer.call({ method: 'project/list', params: { limit: 2 } }))
          const roots = array(projects.data).flatMap(project => array(record(project).roots))
          if (roots.length !== 1 || projects.nextCursor) throw new Error('choose-workspace')
          cwd = hiveFolder.parse(record(roots[0]).path)
        }
        if (this.closed) throw new Error('closed')
        result = await this.peer.call({ method: 'thread/start', params: {
          cwd, ...(forRoom && mode === 'full-access' ? { permissionPreset: 'danger-full-access' } : {}),
        } })
      }
      if (this.closed) throw new Error('closed')
      const thread = record(record(result).thread)
      const session = new Session(this.feeds, hiveKey.parse(thread.id), hiveFolder.parse(thread.cwd), agent)
      if (target.kind === 'resume' && (session.sessionId !== target.sessionId ||
        (history?.cwd && session.cwd !== history.cwd))) throw new Error('session-mismatch')
      for (const live of this.streams.values()) {
        if ((live.agent.id === agent.id || (agent.acp && live.agent.acp)) && live.sessionId === session.sessionId) throw new Error('session-collision')
      }
      if (agent.id === 'codex') {
        session.nativeMode = confirmedCodexMode(result)
        if (observe && history && 'permissionMode' in history) {
          session.nativeMode ??= history.permissionMode
          session.lastConfirmedMode = history.lastConfirmedMode
        }
        session.options = codexOptions
        session.title = goCodexTitle(thread) ?? history?.title
        session.needsResume = observe && !history?.activeTurnId
      } else if (agent.acp) {
        const modes = await this.acp!.callHive({ method: 'dsh/sessionModes', params: {
          backend: agent.acp, sessionId: session.sessionId,
        } }).catch(() => undefined)
        if (this.closed) throw new Error('closed')
        const catalog = acpModeCatalog(agent.acp, modes)
        session.options = catalog.options
        session.nativeMode = catalog.current
      }
      if (history) {
        session.turn = history.turn
        session.seq = history.seq
        session.turnId = history.activeTurnId
        session.busy = !!session.turnId
        for (const event of history.events) {
          if (event.type === 'user.message' && typeof event.id === 'string') session.seenUserItems.add(event.id)
          this.feeds.append(session.feed, event)
        }
      }
      this.streams.set(session.streamId, session)
      session.state()
      try {
        if (agent.id === 'dsh') {
          session.nativeMode = 'default'
          session.native = new DshSession(this.dsh!, session.sessionId)
          await session.native.follow(this.lifetime.signal, (kind, answer) => {
            if (!session.busy || this.closed) return
            if (answer && kind === 'completed') session.message(String(session.turn), answer)
            session.finish(kind)
            this.publish()
          }, () => this.forget(session))
        } else if (agent.acp) {
          this.streams.set('session:' + session.sessionId, session)
          await this.acp!.openStream({ streamId: session.streamId, sessionId: session.sessionId })
        } else await this.peer.openStream({ streamId: session.streamId, threadId: session.sessionId })
        if (!this.streams.has(session.streamId) || this.closed) throw new Error('closed')
        // A new room thread must confirm full access on creation. Never retry
        // an ambiguous elevation through thread/resume.
        if (forRoom && target.kind === 'create' && agent.id === 'codex' && mode === 'full-access' && session.mode !== mode) throw new ModeUnavailable()
        // Go sends 'default' even for adapters without a permission picker.
        const backendDefault = mode === 'default' && (!session.options.length ||
          (forRoom && session.mode && !session.options.some(option => option.id === 'default')))
        if (mode && session.mode !== mode && !backendDefault) {
          await this.setMode(session, mode)
        }
        if (agent.id === 'codex' && !forRoom) {
          const catalog = await loadModelDirectory({
            request: (method, params) => this.peer.call({ method, params }),
          }).catch(() => undefined)
          if (!this.streams.has(session.streamId) || this.closed) throw new Error('closed')
          if (catalog) {
            const effective = projectCodexModel(result)
            const saved = projectCodexModel(thread)
            session.currentModel = effective.model ?? saved.model ?? history?.model ?? catalog.default.model
            session.currentEffort = effective.reasoningEffort ?? saved.reasoningEffort ?? history?.effort
            session.models = catalog.models
            session.state()
          }
          if (history?.goalActive) {
            const goal = await this.peer.call({ method: 'thread/goal/get', params: { threadId: session.sessionId } })
              .catch(() => undefined)
            if (!this.streams.has(session.streamId) || this.closed) throw new Error('closed')
            session.goal(record(goal).goal)
          }
        }
      } catch (error) {
        this.forget(session)
        await this.closeStream(session).catch(() => {})
        throw error
      }
      // Do not expose a partially opened room to other calls on this connection.
      if (!forRoom) {
        this.sessions.set(session.key, session)
        this.publish()
      }
      return session
    } finally { this.opening = false }
  }

  async call(payload: unknown, logger?: SafeLogger): Promise<
    { ok: true; result: unknown; error?: never } | { ok: false; result?: never; error: { code: string; message: string } }
  > {
    const parsed = hiveEnvelope.safeParse(payload)
    if (!parsed.success) return rejectedRequest(payload, parsed.error.issues[0]!, logger)
    try {
      return { ok: true, result: await this.dispatch(parsed.data.args.request) }
    } catch (error) {
      if (error instanceof NotLive) {
        return { ok: false, error: { code: 'not-live', message: 'This session is not running on the Host.' } }
      }
      if (error instanceof RoomLimit) {
        return { ok: false, error: { code: 'busy', message: 'This connection has too many active room members. Remove a member or delete a room.' } }
      }
      if (error instanceof ModeUnavailable) {
        const operation = parsed.data.args.request.op
        logger?.warn('hive request rejected', { operation, field: 'mode', reason: 'unavailable' })
        return { ok: false, error: { code: 'unsupported', message: 'This agent does not offer the selected mode. Choose its default mode.' } }
      }
      if (error instanceof ModeBusy) {
        return { ok: false, error: { code: 'busy', message: 'Wait for the current turn or permission change to finish.' } }
      }
      return { ok: false, error: { code: 'failed', message: 'Agent operation could not be confirmed.' } }
    }
  }

  private async dispatch(req: z.infer<typeof hiveRequest>, visitor?: VisitingSeat): Promise<unknown> {
    if (this.closed) throw new Error('closed')
    if (req.op === 'list') return {
      // Go already supplies the native DSH drawer. Keep explicit probes and Hive seats available.
      backends: this.agents().filter(a => req.only ? req.only.includes(a.id) : !req.mode || a.id !== 'dsh').map(a => ({ id: a.id, label: a.label, kind: a.id.startsWith('acp:') ? 'acp' : 'native',
        installed: true, resumable: a.id === 'codex' || !!a.acp })),
      live: Array.from(this.sessions.values(), session => session.view()),
    }
    if (req.op === 'frames') {
      this.feeds.receive(req.node, req.frames)
      return {}
    }
    if (req.op === 'preview') {
      const agent = this.agent(req.backend)
      if (!agent.acp && agent.id !== 'codex') throw new Error('unsupported')
      const { events, hasEarlier } = agent.acp
        ? await this.acpHistory(agent.acp, req.sessionId, req.cwd, req.limit)
        : await this.codexHistory(req.sessionId, req.cwd, req.limit)
      return { events, hasEarlier }
    }
    if (req.op === 'sessions') {
      const agent = this.agent(req.backend)
      if (agent.acp) return { sessions: await this.acpSessions(agent.acp, req.cwd) }
      if (agent.id !== 'codex') return { sessions: [] }
      const filter = req.cwd && req.cwd !== '~' ? { cwd: req.cwd } : {}
      // The Go sessions response has no continuation token. Follow all bounded
      // App Server pages, including pages emptied by the workspace filter.
      const sessions = new Map<string, { id: string; cwd: unknown; title: string | undefined; updatedAt: number | undefined; model: string | undefined }>()
      const collect = async (archived: boolean) => {
        for await (const page of codexHistoryPages(params =>
          this.peer.call({ method: 'thread/list', params: { ...params, ...filter, archived } }))) {
          if (this.closed) throw new Error('closed')
          for (const thread of page) {
            const id = string(thread.id)
            if (!id) continue
            const updatedAt = goCodexUpdatedAt(thread.updatedAt)
            const previous = sessions.get(id)
            if (previous && (archived || (previous.updatedAt ?? -1) >= (updatedAt ?? -1))) continue
            const label = goCodexTitle(thread)
            const prefix = archived ? (req.lang === 'zh' ? '[归档·只读] ' : '[Archived] ')
              : thread.historyOnly === true ? (req.lang === 'zh' ? '[只读] ' : '[Read only] ') : ''
            sessions.set(id, {
              id: archived ? archivedCodexPrefix + id : id,
              cwd: thread.cwd,
              title: prefix ? prefix + (label || id) : label,
              updatedAt,
              model: projectCodexModel(thread).model,
            })
          }
        }
      }
      await collect(false)
      if (process.env.DSH_REMOTE_CODEX_ARCHIVED_PREVIEWS === '1') await collect(true)
      return { sessions: [...sessions.values()].sort((a, b) => (b.updatedAt ?? -1) - (a.updatedAt ?? -1)) }
    }
    if (req.op === 'open') {
      return (await this.open(this.agent(req.backend), req.target, req.mode, false,
        req.backend === 'codex' && req.target.kind === 'resume')).attachment()
    }
    if (req.op === 'room-open') {
      if (req.agents[0]!.includes('@') || this.rooms.size >= 16) throw new Error('invalid-room')
      for (const [id, mode] of Object.entries(req.modes ?? {})) {
        if (!req.agents.includes(id)) throw new ModeUnavailable()
        if (id.includes('@')) {
          if (mode !== (id.startsWith('codex@') ? 'auto' : 'default')) throw new ModeUnavailable()
        } else if (!acceptsMode(this.agent(id), mode)) throw new ModeUnavailable()
      }
      if (req.first?.some(a => !req.agents.includes(a))) throw new Error('unknown-seat')
      const agents = req.agents.map(address => {
        const [id, host] = address.split('@')
        if (!host) return this.agent(id!)
        const remote = this.feeds.remoteAgent(host, id!)
        return { host, agent: { id: remote.id, label: remote.label ?? remote.id }, cwd: req.folders?.[host] }
      })
      const occupied = this.occupied()
      if (occupied + agents.filter(a => !('host' in a)).length > maxRoomMembers) throw new RoomLimit()
      const members: (Session | Guest)[] = []
      try {
        for (const agent of agents) {
          if ('host' in agent) members.push(agent)
          else members.push(await this.open(agent, { kind: 'create', cwd: req.cwd }, req.modes?.[agent.id], true))
        }
        for (const member of members) {
          if ('host' in member) this.feeds.remoteAgent(member.host, member.agent.id)
          else if (!this.streams.has(member.streamId)) throw new Error('closed')
        }
      } catch (error) {
        for (const member of members) {
          if ('host' in member) continue
          this.forget(member)
          await this.closeStream(member).catch(() => {})
        }
        throw error
      }
      const room = new Room(this.feeds, members, req.title ?? req.text.slice(0, 80), req.each === true,
        async (key, text) => {
          const result = await this.dispatch({ op: 'submit', key, input: { text, clientMessageId: randomUUID() } })
          if (!record(result).accepted) throw new Error('not-accepted')
        },
        async key => {
          const result = await this.dispatch({ op: 'cancel', key })
          if (record(result).outcome !== 'requested') throw new Error('unknown')
        })
      for (const member of members) if (!('host' in member)) this.sessions.set(member.key, member)
      this.rooms.set(room.id, room)
      this.publish()
      try {
        await room.say(req.text, undefined, true, req.each ? undefined : req.first)
      } catch (error) {
        // Opening sends settle individually. Only pre-dispatch validation can fail here.
        await this.deleteRoom(room)
        throw error
      }
      // Settings can delete the published room while the opening sends settle.
      if (this.rooms.get(room.id) !== room) throw new Error('unknown-room')
      return { room: room.id }
    }
    if ('room' in req) {
      if (req.op === 'room-delete' && this.deletedRooms.has(req.room)) return {}
      const room = this.rooms.get(req.room)
      if (!room) throw new Error('unknown-room')
      if (this.changingRooms.has(room.id)) throw new Error('busy')
      if (req.op === 'room-delete') {
        await this.deleteRoom(room)
        return {}
      }
      if (req.op === 'room-seat-remove' || req.op === 'room-seat-rebind') {
        this.changingRooms.add(room.id)
        try { return await this.replaceSeat(room, req) }
        finally { this.changingRooms.delete(room.id) }
      }
      if (req.op === 'room-seat-mode') {
        await room.setSeatMode(req.seat, req.mode, async key => {
          const member = this.sessions.get(key)
          if (!member || member.room !== room || member.seat !== req.seat) throw new ModeUnavailable()
          await this.setMode(member, req.mode)
        })
        return {}
      }
      if (req.op === 'room-add') return room.add(req.title, req.to)
      if (req.op === 'room-assign') await room.assign(req.task, req.to)
      if (req.op === 'room-stop') await room.stop()
      if (req.op === 'room-say') await room.say(req.text, req.to)
      return {}
    }
    const session = this.sessions.get(req.key)
    if (!session && req.op === 'attach') {
      const nativeId = req.key.startsWith('codex/') ? req.key.slice('codex/'.length) : ''
      if (!nativeId || !this.available()) throw new NotLive()
      try {
        return (await this.open(this.agent('codex'), { kind: 'resume', sessionId: nativeId }, undefined, false, true)).attachment()
      } catch {
        throw new NotLive()
      }
    }
    if (!session) throw new NotLive()
    if (session.visitor && (req.op === 'mode' || req.op === 'close' ||
      (req.op === 'submit' && visitor !== session.visitor))) throw new Error('seat-unavailable')
    if (session.room && this.changingRooms.has(session.room.id) && req.op !== 'cancel') throw new Error('busy')
    const threadId = session.sessionId
    const backend = this.agent(session.agent.id).acp
    if (req.op === 'mode') {
      if (session.room) throw new ModeUnavailable()
      if (session.agent.id === 'codex' && session.busy && session.modeChange === 'idle') {
        if (!acceptsMode(session.agent, req.mode)) throw new ModeUnavailable()
        session.deferredMode = req.mode
        session.emit('notice', { level: 'info', text: 'The permission mode will change after the current Codex turn ends.' })
        return { mode: req.mode, deferred: true }
      }
      await this.setMode(session, req.mode)
      return { mode: session.mode, synthetic: session.syntheticBypass }
    }
    if (req.op === 'attach') return session.attachment()
    if (session.modeChange === 'pending' || (req.op === 'submit' && session.modeChange === 'unconfirmed')) throw new Error('mode-unconfirmed')
    if (req.op === 'put-file') {
      if (!this.uploadCodexFile || session.agent.id !== 'codex' || session.room || session.visitor) {
        throw new Error('upload-unavailable')
      }
      const part = this.files.receive(session.key, req.name, req.data, req.more, req.upload)
      if (part.upload !== undefined) return part
      return this.uploadCodexFile(session.sessionId, req.name, part.bytes, this.lifetime.signal, () => {
        if (this.closed || this.sessions.get(session.key) !== session) throw new Error('closed')
      })
    }
    if (req.op === 'context') {
      if (!session.context) throw new Error('context-unavailable')
      return session.context
    }
    if (req.op === 'account') {
      if (session.agent.id !== 'codex' || session.room || session.visitor) throw new Error('unsupported')
      const [account, quota] = await Promise.all([
        this.peer.call({ method: 'account/read', params: {} }),
        this.peer.call({ method: 'account/rateLimits/read', params: {} }).catch(() => undefined),
      ])
      return { ...record(account), ...record(quota) }
    }
    if (req.op === 'model') {
      if (session.room || session.visitor || !session.models?.has(req.model)) return { kind: 'unavailable' }
      if (req.model !== session.model) {
        const { current } = session.reasoning
        session.selectedModel = req.model
        session.selectedEffort = session.reasoning.levels.some(({ id }) => id === current) ? current : null
        session.emit('model.changed', { model: req.model, source: 'user' })
        session.emit('effort.changed', { effort: session.selectedEffort })
        session.state()
      }
      return { kind: 'switched' }
    }
    if (req.op === 'effort') {
      const { levels } = session.reasoning
      if (session.room || session.visitor || !levels.length ||
          (req.effort !== null && !levels.some(({ id }) => id === req.effort))) {
        throw new Error('effort-unavailable')
      }
      session.selectedEffort = req.effort
      session.emit('effort.changed', { effort: req.effort })
      session.state()
      return {}
    }
    if (req.op === 'submit') {
      const { clientMessageId, text, images = [] } = req.input
      if (images.length && (session.agent.id !== 'codex' || session.room || session.visitor ||
        images.reduce((bytes, image) => bytes + Buffer.byteLength(image.base64, 'base64'), 0) > maxGoImageBytes)) {
        return { accepted: false, reason: 'Image input is unavailable or exceeds 2 MiB.', dropped: true }
      }
      const input = codexPromptInput([
        ...(text ? [{ type: 'text', text }] : []),
        ...images.map(({ mediaType, base64: data }) => ({ type: 'image', mediaType, data })),
      ])
      if (!input) return { accepted: false, reason: 'Unsupported image input.', dropped: true }
      if (session.submitted.has(clientMessageId) || session.queued.has(clientMessageId) || session.submitted.size >= 2048) {
        return { accepted: false, reason: 'busy', dropped: true }
      }
      if (text.trim() === '/quota' && !images.length && session.agent.id === 'codex' && !session.room && !session.visitor) {
        session.submitted.add(clientMessageId)
        const quota = await this.peer.call({ method: 'account/rateLimits/read', params: {} }).catch(() => undefined)
        if (this.closed || this.sessions.get(session.key) !== session) throw new NotLive()
        session.userMessage(req.input)
        session.emit('notice', { level: 'info', text: formatCodexWeeklyQuota(quota) })
        session.state()
        return { accepted: true }
      }
      if (req.placement === 'steer') {
        if (session.agent.id !== 'codex') {
          return { accepted: false, reason: 'No active Codex turn to steer.', dropped: true }
        }
        if (!session.busy || !session.turnId) {
          // Go may send from a feed that missed turn/started or just ended.
          // Confirm the target before choosing steer or a fresh turn.
          const turn = session.turn
          const metadata = record(await this.peer.call({ method: 'thread/read', params: { threadId, includeTurns: false } }))
          const thread = record(metadata.thread)
          const status = thread.id === threadId ? string(record(thread.status).type) : undefined
          const history = status === 'active'
            ? await this.peer.call({ method: 'dsh/sessionHistory', params: { threadId, maxMessages: 1 } }) : undefined
          if (this.closed || this.sessions.get(session.key) !== session) throw new NotLive()
          if (session.turn !== turn || session.modeChange !== 'idle' || session.submitted.has(clientMessageId)
            || session.queued.has(clientMessageId) || session.submitted.size >= 2048) {
            return { accepted: false, reason: 'busy', dropped: true }
          }
          const turnId = isCodexNativeHistoryPage(history, 'codex:' + threadId) ? history.activeTurnId : undefined
          if (turnId !== undefined && (!session.turnId || session.turnId === turnId)) {
            session.frame('turn/started', { turn: { id: turnId } })
            this.publish()
          } else if ((status !== 'idle' && status !== 'notLoaded') || session.busy) {
            return { accepted: false, reason: 'No active Codex turn could be confirmed. Try again once the session updates.', dropped: true }
          }
        }
        if (session.busy && session.turnId) {
          session.submitted.add(clientMessageId)
          session.pendingUserPrompts.set(clientMessageId, promptDigest(input))
          try {
            await this.peer.call({ method: 'turn/steer', params: { threadId, expectedTurnId: session.turnId, input } })
          } catch (error) {
            session.pendingUserPrompts.delete(clientMessageId)
            throw error
          }
          session.userMessage(req.input)
          return { accepted: true }
        }
      }
      if (session.busy) {
        if (req.placement === 'followup' && session.agent.id === 'codex' && !session.room && !session.visitor
          && session.queued.size < 8) {
          session.queued.set(clientMessageId, req.input)
          session.queueState()
          return { accepted: true }
        }
        return { accepted: false, reason: 'busy', dropped: true }
      }
      session.submitted.add(clientMessageId)
      session.busy = true
      const turn = ++session.turn
      if (session.agent.id === 'codex') session.pendingUserPrompts.set(clientMessageId, promptDigest(input))
      session.userMessage(req.input)
      session.emit('turn.start', { origin: 'user' })
      session.state()
      this.publish()
      try {
        if (session.native) {
          await session.native.submit(text)
          return { accepted: true }
        }
        if (backend) {
          const reply = record(await this.acp!.callHive({ method: 'session/prompt', params: { backend, sessionId: threadId, prompt: [{ type: 'text', text }] } }))
          if (!reply.accepted) throw new Error('not-accepted')
          if (session.busy && session.turn === turn) session.turnId = string(reply.turnId) ?? String(turn)
          return { accepted: true }
        }
        if (session.needsResume) {
          const resumed = await this.peer.call({ method: 'thread/resume', params: { threadId } })
          session.nativeMode = confirmedCodexMode(resumed)
          session.lastConfirmedMode = undefined
          session.needsResume = false
          session.state()
        }
        const effort = session.selectedEffort === null ? session.reasoning.defaultEffort : session.selectedEffort
        const result = record(await this.peer.call({ method: 'turn/start', params: {
          threadId, input,
          ...(session.selectedModel === undefined ? {} : { model: session.selectedModel }),
          ...(effort === undefined ? {} : { effort }),
        } }))
        if (session.busy && session.turn === turn) session.turnId ??= string(record(result.turn).id)
        return { accepted: true }
      } catch (error) {
        session.pendingUserPrompts.delete(clientMessageId)
        if (session.busy && session.turn === turn && !session.turnId) {
          session.finish('failed')
          this.publish()
        }
        throw error
      }
    }
    if (req.op === 'cancel') {
      if (req.target && (req.target.instanceId !== session.instanceId || req.target.turnToken !== session.turn)) return { outcome: 'unknown' }
      if (session.native) return { outcome: await session.native.cancel() ? 'requested' : 'unknown' }
      if (!session.turnId) {
        return { outcome: 'unknown' }
      }
      if (backend) await this.acp!.call({ method: 'session/cancel', params: { sessionId: threadId } })
      else await this.peer.call({ method: 'turn/interrupt', params: { threadId, turnId: session.turnId } })
      return { outcome: 'requested' }
    }
    if (req.op === 'permission' || req.op === 'ask-answer') {
      const requestHandle = req.op === 'permission' ? req.requestId
        : Array.from(session.approvals).find(([, ask]) => ask.id === req.ask)?.[0]
      const chosen = req.op === 'permission' ? req.decision.kind : req.option
      if (!requestHandle || !session.approvals.has(requestHandle)) {
        const previous = req.op === 'permission' ? session.consumed.get(req.requestId)
          : Array.from(session.consumed.values()).includes(req.ask)
        if (chosen === 'allow-once' && previous) return { already: 'allowed' }
        throw new Error('unknown-approval')
      }
      await this.answer(session, requestHandle, chosen === 'allow-once')
      return {}
    }
    if (session.room || session.busy || session.approvals.size) throw new Error('busy')
    this.forget(session)
    await this.closeStream(session)
    return {}
  }

  private async deleteRoom(room: Room) {
    this.rooms.delete(room.id)
    this.deletedRooms.add(room.id)
    if (this.deletedRooms.size > 64) {
      const oldest = this.deletedRooms.values().next().value!
      this.deletedRooms.delete(oldest)
      this.feeds.remove(this.feeds.id + '/t/' + oldest)
    }
    room.delete()
    const members = Array.from(this.sessions.values()).filter(s => s.room === room)
    await Promise.all(members.map(s => this.releaseMember(s)))
  }

  private async releaseMember(session: Session) {
    // Start cancellation while the original key still resolves. Do not route
    // late approvals or stream events to a replacement with the same seat.
    const cancel = session.busy && this.sessions.get(session.key) === session
      ? this.dispatch({ op: 'cancel', key: session.key }) : undefined
    this.forget(session)
    await Promise.allSettled([cancel, this.closeStream(session)])
  }

  private async replaceSeat(room: Room, req: Extract<z.infer<typeof hiveRequest>, { op: 'room-seat-remove' | 'room-seat-rebind' }>) {
    const old = room.member(req.seat)
    const bound = 'host' in old ? undefined : this.sessions.get(old.key)
    const local = bound === old ? bound : undefined
    let next: Session | Guest | undefined
    if (req.op === 'room-seat-rebind') {
      if (local && (local.busy || local.approvals.size || local.modeChange === 'pending')) throw new Error('busy')
      const address = req.agent ?? ('host' in old ? old.agent.id + '@' + old.host : old.agent.id)
      const [id, host] = address.split('@')
      const cwd = req.cwd ?? old.cwd
      if (host) {
        if (req.session || (req.mode && req.mode !== (id === 'codex' ? 'auto' : 'default'))) throw new ModeUnavailable()
        const remote = this.feeds.remoteAgent(host, id!)
        next = { host, agent: { id: remote.id, label: remote.label ?? remote.id }, cwd }
      } else {
        if (!local && this.occupied() >= maxRoomMembers) throw new RoomLimit()
        const agent = this.agent(id!)
        const prefix = agent.id + '/'
        if (req.session && !req.session.startsWith(prefix)) throw new Error('session-mismatch')
        const target = req.session
          ? { kind: 'resume' as const, sessionId: hiveKey.parse(req.session.slice(prefix.length)), cwd }
          : { kind: 'create' as const, cwd }
        next = await this.open(agent, target, req.mode, true)
      }
    }
    try {
      if (next && !('host' in next) && (this.closed || this.streams.get(next.streamId) !== next)) throw new Error('closed')
      room.replace(req.seat, next)
    } catch (error) {
      if (next && !('host' in next)) {
        this.forget(next)
        await this.closeStream(next).catch(() => {})
      }
      throw error
    }
    if (next && !('host' in next)) this.sessions.set(next.key, next)
    if (local) await this.releaseMember(local)
    this.publish()
    return {}
  }

  private async closeStream(session: Session) {
    if (session.native) return session.native.close()
    const peer = session.agent.acp ? this.acp! : this.peer
    return peer.closeStream({ streamId: session.streamId })
  }

  // A settings change keeps the parent peer alive. Release only Hive streams.
  disable() {
    const sessions = new Set(this.streams.values())
    this.close()
    for (const session of sessions) void this.closeStream(session).catch(() => {})
  }

  close() {
    this.closed = true
    this.guests.close()
    this.lifetime.abort()
    for (const session of this.sessions.values()) session.syntheticBypass = false
    this.deletedRooms.clear()
    this.rooms.clear()
    this.files.clear()
    this.sessions.clear()
    this.streams.clear()
  }
}
