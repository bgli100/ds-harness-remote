import { setTimeout as delay } from 'node:timers/promises'
import { moveBefore } from '../virtual-order.js'
import { CodexManualOrder } from './virtual-order.js'
import { commandMessages, type CommandMessages } from './command-locale.js'
import { commandCatalog, parseCommand, permissionLabel, goalCommand, formatDiff, formatSkills, type CommandFeatures } from './virtual-commands.js'
import { DesktopUploadReceipts } from '../desktop-upload-receipts.js'
import type { DisplaySession } from '@ds-harness-remote/client-core'
import { CodexRemoteClient, projectCodexThread } from '@ds-harness-remote/client-core'
import type { CodexPermissionPreset } from '@ds-harness-remote/protocol'
import type { HarnessSessionGeneration } from '../harness-version.js'
import { SafeCodedError } from '../safe-error.js'
import { CodexSessionHistoryCache } from '../session-history-cache.js'
import type { RemoteTypertGatewayTarget, TypertGatewayRequest, TypertRpcResult } from '../typert-gateway-contract.js'
import {
  normalizeVirtualHistoryTurnWindow,
  VIRTUAL_HISTORY_MAX_MESSAGES,
  VirtualHistoryResponseTooLargeError,
  type VirtualHistoryTurnWindow,
} from '../virtual-history-pagination.js'
import { codexPermissionPresetFromResponse } from './permissions.js'
import { formatCodexWeeklyQuota } from './weekly-quota.js'
import type {
  CatalogState,
  CodexModelDirectory,
  CodexModelSelection,
  CodexVirtualWorkspaceView,
} from './virtual-catalog.js'
import {
  addSessionToWorkspace,
  CODEX_PROVIDER,
  codexModelParams,
  codexProjectWorkspaceId,
  containsPath,
  displayTitle,
  isCodexDirectoryListing,
  loadCatalog,
  loadModelDirectory,
  modelCatalog,
  modelSelection,
  modelSelectionProjection,
  nativeVisibleWorkspaces,
  nativeWorkspace,
  nativeWorkspaceBaseline,
  registerCodexWorkspace,
} from './virtual-catalog.js'
import type { CodexImageAttachmentEntry, FollowState, PendingApproval } from './virtual-contract.js'
import { codexThreadPages } from './thread-pages.js'
import {
  AsyncValueQueue,
  business,
  carrierArgs,
  CODEX_DEFAULT_PERMISSION,
  CODEX_IMAGE_ATTACHMENT_PREFIX,
  codexImageLimitsProjection,
  codexPermissionCatalog,
  codexPermissionsProjection,
  codexPromptInput,
  fail,
  failFrom,
  failure,
  isCodexPermissionPreset,
  isHostWorkspaceEndpoint,
  isHostWorkspaceStreamEndpoint,
  isLegacySessionHistoryUnsupported,
  ok,
  requestArg,
  SESSION_SEARCH_RESULT_LIMIT,
  SESSION_SEARCH_SNIPPET_CODE_POINTS,
  sessionIdFromAddress,
  success,
  truncateCodePoints,
} from './virtual-contract.js'
import { CodexEventCarrier } from './virtual-event-carrier.js'
import type { CodexNativeHistory, CodexNativeHistoryPage } from './virtual-history.js'
import {
  adaptCodexHistoryPage,
  enforceCodexHistoryPageBudget,
  isCodexNativeHistoryPage,
  paginateCodexNativeHistory,
  projectCodexNativeHistory,
  shiftHistoryPage,
} from './virtual-history.js'
import { CodexLiveProjection } from './virtual-live.js'
import type { CodexUsageState } from './virtual-usage.js'
import { usageProjectionValues } from './virtual-usage.js'
import type { CodexClientLike, JsonRecord } from './virtual-values.js'
import {
  array,
  boundedCodexHistoryPageSize,
  errorCode,
  nativeThreadId,
  optionalInteger,
  optionalNonNegativeInteger,
  optionalPositiveInteger,
  record,
  requiredString,
  string,
} from './virtual-values.js'

// Workspace/session catalog reads are shared by several native controllers
// during Web startup. Keep the short-lived snapshot so opening a Workspace and
// its Session does not issue the same project/thread pages back-to-back.
const CODEX_CATALOG_CACHE_MS = 2_000
const CODEX_RECENT_THREADS_INTERVAL_MS = 10_000

function sessionRunning(session: DisplaySession): boolean {
  return session.status === 'running' || session.status === 'waiting'
}

/**
 * A plugin-owned virtual Harness target. It projects CodeX Thread/Turn data at
 * the existing Typert carrier boundary, so every UI layer above the
 * official Workspace and Session controllers remains native DSH.
 */
export class CodexVirtualHarness implements RemoteTypertGatewayTarget {
  private readonly live: CodexLiveProjection
  private readonly events: CodexEventCarrier


  private catalog?: CatalogState
  private cachedWorkspaceBaseline?: ReturnType<typeof nativeWorkspaceBaseline>
  private readonly workspaceStreams = new Set<AsyncValueQueue>()
  private readonly controlStreams = new Set<AsyncValueQueue>()
  private readonly eventStreams = new Map<string, AsyncValueQueue>()
  private readonly follows = new Set<FollowState>()
  private readonly pendingRequestIds = new Map<string, string>()
  private readonly pendingApprovals = new Map<string, PendingApproval>()
  private readonly pendingThreads = new Map<string, JsonRecord>()
  private readonly blankThreads = new Set<string>()
  private readonly provisionalTitles = new Map<string, string>()
  private readonly deletedSessions = new Set<string>()
  private readonly selectedModels = new Map<string, CodexModelSelection>()
  private readonly nextModels = new Map<string, CodexModelSelection>()
  private readonly selectedPermissions = new Map<string, CodexPermissionPreset>()
  private readonly lastConfirmedPermissions = new Map<string, CodexPermissionPreset>()
  private readonly usageStates = new Map<string, CodexUsageState>()
  private readonly imageAttachments = new Map<string, CodexImageAttachmentEntry>()
  private modelDirectory?: CodexModelDirectory
  private modelDirectoryPromise?: Promise<CodexModelDirectory>
  private catalogPromise?: Promise<CatalogState>
  private readonly recentThreadsTimer: ReturnType<typeof setInterval>
  private checkingRecentThreads = false
  private catalogLoadedAt = 0
  private lastProjectionSeq = 0
  private orderQueue = Promise.resolve()
  private commandSeq = 0
  private messages = commandMessages('en')

  setCommandLocale(locale: string): void {
    const next = commandMessages(locale)
    if (next === this.messages) return
    this.messages = next
    this.events.emitRemoteEvent('commands/change', [])
    this.events.emitRemoteEvent('permission-presets/catalog-changed', [])
    for (const sessionId of new Set([...this.follows].map(follow => follow.sessionId))) {
      this.events.publishProjection(sessionId, 'permissions',
        this.permissionsProjection(sessionId), this.nextProjectionSeq())
    }
  }

  private selectedWorkspaceId?: string
  private lastOpenedSessionId?: string
  private readonly openedWorkspaceSessions = new Map<string, string>()
  private closed = false

  constructor(
    private readonly client: CodexClientLike,
    private readonly host: { deviceId: string; name: string },
    private sessionGeneration: HarnessSessionGeneration = 'legacy',
    private readonly hostCarrier?: RemoteTypertGatewayTarget,
    private readonly historyCache: CodexSessionHistoryCache = new CodexSessionHistoryCache(),
    private readonly commands: CommandFeatures = {},
    private readonly order = new CodexManualOrder(),
    private readonly projectManagement = false,
  ) {
    const owner = this
    this.live = new CodexLiveProjection({
      readHistoryPage: (...args) => owner.readHistoryPage(...args),
      models: (...args) => owner.models(...args),
      get pendingRequestIds() { return owner.pendingRequestIds },
      get follows() { return owner.follows },
      sessionTitle: (...args) => owner.sessionTitle(...args),
      modelSelection: (...args) => owner.modelSelection(...args),
      permissionsProjection: (...args) => owner.permissionsProjection(...args),
      permissionSelection: (...args) => owner.permissionSelection(...args),
      get sessionGeneration() { return owner.sessionGeneration },
      get client() { return owner.client },
      get closed() { return owner.closed },
      rememberOpenedSession: (...args) => owner.rememberOpenedSession(...args),
      forgetDeletedSession: sessionId => owner.forgetDeletedSession(sessionId),
      nextProjectionSeq: (...args) => owner.nextProjectionSeq(...args),
      updateThreadName: (...args) => owner.updateThreadName(...args),
      publishSessionTitle: (sessionId, title, seq) => owner.publishListProjection(sessionId, 'title', title, seq),
      publishProjection: (...args) => owner.events.publishProjection(...args),
      usageState: sessionId => owner.usageStates.get(sessionId),
      updateUsageState: (sessionId, state) => {
        owner.usageStates.set(sessionId, state)
      },
      setPermissionSelection: (...args) => owner.setPermissionSelection(...args),
      releasePermission: sessionId => owner.releasePermission(sessionId),
      emitRemoteEvent: (...args) => owner.events.emitRemoteEvent(...args),
      get selectedModels() { return owner.selectedModels },
      refreshAndPublishWorkspaces: (...args) => owner.refreshAndPublishWorkspaces(...args),
      get pendingApprovals() { return owner.pendingApprovals },
      emitApproval: (...args) => owner.events.emitApproval(...args),
      get imageAttachments() { return owner.imageAttachments },
      openJournal: (threadId, cursor) => owner.historyCache.openJournal(threadId, cursor),
      advanceJournal: (threadId, seq) => owner.historyCache.advanceJournal(threadId, seq),
      invalidateThreadHistory: threadId => owner.historyCache.invalidateThread(threadId),
      get historyCache() { return owner.historyCache },
    })
    this.events = new CodexEventCarrier({
      get workspaceStreams() { return owner.workspaceStreams },
      refreshCatalog: (...args) => owner.refreshCatalog(...args),
      get selectedWorkspaceId() { return owner.selectedWorkspaceId },
      get controlStreams() { return owner.controlStreams },
      get host() { return owner.host },
      get eventStreams() { return owner.eventStreams },
      currentCatalog: (...args) => owner.currentCatalog(...args),
      get pendingApprovals() { return owner.pendingApprovals },
      get client() { return owner.client },
    })
    this.recentThreadsTimer = setInterval(() => { void this.checkRecentThreads() }, CODEX_RECENT_THREADS_INTERVAL_MS)
    this.recentThreadsTimer.unref()
  }

  static remote(
    core: ConstructorParameters<typeof CodexRemoteClient>[0],
    host: { deviceId: string; name: string },
    sessionGeneration: HarnessSessionGeneration = 'legacy',
    hostCarrier?: RemoteTypertGatewayTarget,
    historyCache?: CodexSessionHistoryCache,
    features: { codexCommands?: boolean; workspaceGit?: boolean; codexProjectManagement?: boolean } = {},
    order = new CodexManualOrder(),
  ): CodexVirtualHarness {
    return new CodexVirtualHarness(new CodexRemoteClient(core), host, sessionGeneration, hostCarrier, historyCache, {
      codexCommands: features.codexCommands,
      ...(features.workspaceGit ? { diff: (sessionId, signal) => core.rpc('workspace.git.diff', { sessionId }, signal) } : {}),
    }, order, features.codexProjectManagement)
  }

  async workspaces(signal?: AbortSignal): Promise<CodexVirtualWorkspaceView[]> {
    return (await this.refreshCatalog(signal)).workspaces
  }

  async selectWorkspace(workspaceId: string, signal?: AbortSignal, restoreSessionId?: string): Promise<CodexVirtualWorkspaceView> {
    const catalog = await this.refreshCatalog(signal)
    const workspace = (restoreSessionId === undefined ? undefined
      : catalog.workspaces.find(item => item.sessionIds.includes(restoreSessionId)))
      ?? catalog.workspaces.find(item => item.workspaceId === workspaceId)
    if (workspace === undefined) throw new SafeCodedError('WORKSPACE_NOT_FOUND', 'The selected CodeX workspace is no longer available.')
    this.selectedWorkspaceId = workspace.workspaceId
    this.cachedWorkspaceBaseline = nativeWorkspaceBaseline(catalog, this.selectedWorkspaceId)
    return workspace
  }

  get workspaceBaseline(): ReturnType<typeof nativeWorkspaceBaseline> | undefined {
    return this.cachedWorkspaceBaseline
  }

  get openedSessionId(): string | undefined {
    return this.lastOpenedSessionId
  }

  get openedWorkspaceSelection(): { workspaceId: string; sessionId: string } | undefined {
    const sessionId = this.lastOpenedSessionId
    if (sessionId === undefined) return undefined
    const workspace = this.catalog?.workspaces.find(item => item.sessionIds.includes(sessionId))
    return workspace === undefined ? undefined : { workspaceId: workspace.workspaceId, sessionId }
  }

  get openedSessions(): ReadonlyMap<string, string> {
    return new Map(this.openedWorkspaceSessions)
  }

  private rememberOpenedSession(sessionId: string): void {
    if (this.closed) return
    this.lastOpenedSessionId = sessionId
    // Native navigation can open another visible Workspace without replacing
    // this carrier. Remember the actual catalog membership, not its entry URL.
    for (const workspace of this.catalog?.workspaces ?? []) {
      if (!workspace.sessionIds.includes(sessionId)) continue
      this.openedWorkspaceSessions.delete(workspace.workspaceId)
      this.openedWorkspaceSessions.set(workspace.workspaceId, sessionId)
      if (this.openedWorkspaceSessions.size > 64) {
        this.openedWorkspaceSessions.delete(this.openedWorkspaceSessions.keys().next().value!)
      }
    }
  }

  async preferredSessionId(
    signal?: AbortSignal,
    preferredSessionId = this.openedWorkspaceSessions.get(this.selectedWorkspaceId ?? ''),
  ): Promise<string | undefined> {
    signal?.throwIfAborted()
    const catalog = this.catalog
    const selected = catalog?.workspaces.find(workspace => workspace.workspaceId === this.selectedWorkspaceId)
    const selectedSessionIds = new Set(selected?.sessionIds ?? [])
    const sessions = (catalog?.sessions ?? []).filter(session => selectedSessionIds.has(session.id))
    if (sessions.some(session => session.id === preferredSessionId)) return preferredSessionId

    // The Host catalog already validated these IDs. Restore the latest Thread
    // regardless of title or busy status; transient history-read failures must
    // not redirect navigation to an older Thread or a new blank Session.
    // Do not probe Threads here: one busy read can stall workspace recovery.
    return sessions.reduce<DisplaySession | undefined>((latest, session) =>
      latest === undefined || session.updatedAt > latest.updatedAt ? session : latest,
      undefined)?.id
  }

  private readonly desktopFileReceipts = new DesktopUploadReceipts()

  async assertDesktopUploadSession(sessionId: string, signal: AbortSignal): Promise<string> {
    // thread/start is authoritative for a draft even before the workspace
    // catalog refresh can observe its first turn.
    const draft = this.pendingThreads.get(nativeThreadId(sessionId))
    const draftCwd = string(draft?.cwd)
    let catalog = await this.currentCatalog(signal)
    // session/create returns before the background catalog includes the new Thread.
    if (this.pendingThreads.has(nativeThreadId(sessionId)) && !catalog.sessions.some(item => item.id === sessionId)) {
      catalog = this.catalogPromise ? await awaitWithAbort(this.catalogPromise, signal) : await this.refreshCatalog(signal, true)
    }
    // Native sidebar navigation can change the open Session without replacing this carrier.
    const workspace = sessionId === this.lastOpenedSessionId
      ? catalog.workspaces.find(item => item.sessionIds.includes(sessionId))
      : this.selectedWorkspace(catalog)
    if (workspace && draftCwd && containsPath(workspace.path, draftCwd)) return draftCwd
    if (!workspace?.sessionIds.includes(sessionId)) throw new Error('The selected CodeX session is no longer in this workspace.')
    return catalog.sessions.find(item => item.id === sessionId)?.cwd ?? workspace.path
  }

  registerDesktopUpload(sessionId: string, receiptId: string, part: JsonRecord): void {
    this.desktopFileReceipts.register(sessionId, receiptId, part)
  }

  async invoke(request: TypertGatewayRequest): Promise<unknown> {
    const result = await this.dispatch(
      `${request.namespace}/${request.method}`,
      { args: request.args },
      request.signal ?? new AbortController().signal,
    )
    if (result.ok) return result.value
    throw Object.assign(new Error(result.error.message), {
      isDSHRemoteError: true as const,
      code: result.error.code,
      details: result.error.details,
    })
  }

  async dispatch(endpoint: string, payload: unknown, signal: AbortSignal): Promise<TypertRpcResult> {
    try {
      if (isHostWorkspaceEndpoint(endpoint)) {
        if (this.hostCarrier === undefined) return fail('method-not-found', `CodeX virtual Harness does not implement ${endpoint}.`)
        return await this.hostCarrier.dispatch(endpoint, payload, signal)
      }
      const args = carrierArgs(payload)
      switch (endpoint) {
        case '$events/result': return business(await this.events.answerRemoteEvent(args, signal))
        case 'workspace/list': {
          const catalog = await this.refreshCatalog(signal)
          return business(success(nativeWorkspaceBaseline(catalog, this.selectedWorkspaceId)))
        }
        case 'workspace/create': return business(await this.createWorkspace(requestArg(args), signal))
        case 'workspace/rename': return business(await this.renameWorkspace(requestArg(args)))
        case 'workspace/delete': return business(failure('workspace-read-only', 'CodeX virtual Workspaces cannot be deleted.'))
        case 'workspace/insertBefore': {
          const operation = this.orderQueue.then(() => this.moveWorkspace(requestArg(args), signal))
          this.orderQueue = operation.then(() => undefined, () => undefined)
          return business(await operation)
        }
        case 'workspace/insertSessionBefore': return business(await this.moveSession(requestArg(args), signal))
        case 'workspace/archiveSession': return business(await this.archiveSession(requestArg(args), signal))
        case 'session/list': return business(success({ items: await this.sessionSummaries(signal) }))
        case 'session/projections': return business(await this.sessionProjections(requestArg(args), signal))
        case 'session/search': return business(await this.searchSessions(requestArg(args), signal))
        case 'session/create': return business(await this.createSession(requestArg(args), signal))
        case 'session/fork': return business(await this.forkSession(requestArg(args), signal))
        case 'session/history': return business(await this.sessionHistory(requestArg(args), signal))
        case 'session/events':
        case 'session/page': return business(await this.sessionPage(requestArg(args), signal))
        case 'session/prompt': return business(await this.prompt(requestArg(args), signal))
        case 'session/cancel': return business(await this.cancel(requestArg(args), signal))
        case 'session/rename': return business(await this.renameSession(requestArg(args), signal))
        case 'session/updateQueue': return business(failure('queue-item-not-found', 'CodeX does not expose a DSH inbox queue.'))
        case 'session/attachment': return business(await this.attachment(requestArg(args), signal))
        case 'session/modelCatalog':
        case 'models/catalog': return business(success(modelCatalog(await this.models(signal))))
        case 'session/models': {
          const sessionId = requiredString(requestArg(args).sessionId, 'sessionId')
          nativeThreadId(sessionId)
          const directory = await this.models(signal)
          return business(success({
            current: this.modelSelection(sessionId, directory),
            routable: true,
            groups: directory.groups,
            failures: [],
          }))
        }
        case 'session/selectModel': return business(await this.selectModel(requestArg(args), signal))
        case 'session/canOpenWorkspacePath': return business(this.selectedWorkspaceId !== undefined)
        case 'session/openWorkspacePath': return business(failure('bad-request', 'Opening Host paths is unavailable in CodeX mode.'))
        case 'host/describe': return business(success(await this.describeHost(signal)))
        case 'host/listDirectory': return business(await this.listDirectory(requestArg(args), signal))
        case 'directoryPicker/list': {
          // The Workspace picker uses the same Host browser as the Remote dialog.
          // Thread-scoped directory requests continue through host/listDirectory.
          if (this.projectManagement && this.hostCarrier !== undefined) {
            return await this.hostCarrier.dispatch(endpoint, payload, signal)
          }
          return business(await this.listDirectory(requestArg(args), signal))
        }
        case 'skills/list': return business(success({ items: [] }))
        case 'job/kill': return this.hostCarrier === undefined ? business(success({ outcome: 'already-finished' })) : await this.hostCarrier.dispatch(endpoint, payload, signal)
        case 'permissionPresets/catalog': return ok(codexPermissionCatalog(this.messages))
        case 'permissionPresets/set': {
          const request = requestArg(args)
          const sessionId = requiredString(request.sessionId, 'sessionId')
          if (typeof request.preset !== 'string' || !isCodexPermissionPreset(request.preset)) return fail('bad-request', this.messages.invalidPreset)
          const effective = await this.switchPermission(sessionId, request.preset, signal)
          return effective === request.preset
            ? ok({ currentValue: effective })
            : fail('permission-unconfirmed', this.messages.permissionFailed)
        }
        case 'commands/list': return ok(this.commandList(args))
        case 'commands/execute': return ok(await this.executeCommand(args, signal))
        default: return this.hostCarrier === undefined
          ? fail('method-not-found', `CodeX virtual Harness does not implement ${endpoint}.`)
          : await this.hostCarrier.dispatch(endpoint, payload, signal)
      }
    } catch (error) {
      return failFrom(error)
    }
  }

  async open(endpoint: string, payload: unknown, signal: AbortSignal): Promise<AsyncIterable<unknown>> {
    if (isHostWorkspaceStreamEndpoint(endpoint)) {
      if (this.hostCarrier === undefined) {
        throw Object.assign(new Error(`CodeX virtual Harness does not implement stream ${endpoint}.`), {
          isDSHRemoteError: true as const,
          code: 'method-not-found',
          details: {},
        })
      }
      return this.hostCarrier.open(endpoint, payload, signal)
    }
    const args = carrierArgs(payload)
    if (endpoint === 'workspace/follow') return this.events.workspaceFollow(signal)
    if (endpoint === 'session/control') return this.events.sessionControl(signal)
    if (endpoint === 'session/follow') {
      const request = requestArg(args)
      // The active client can negotiate V3 even if its install has no
      // discoverable version manifest. Later page reads use the same format.
      if (request.assistantStream === true) this.sessionGeneration = 'v3'
      return this.live.sessionFollow(request, signal)
    }
    if (endpoint === '$events') return this.events.remoteEvents(signal)
    if (endpoint === 'job/list' || endpoint === 'job/follow') return this.events.emptyJobStream(endpoint, signal)
    if (this.hostCarrier !== undefined) return this.hostCarrier.open(endpoint, payload, signal)
    throw Object.assign(new Error(`CodeX virtual Harness does not implement stream ${endpoint}.`), {
      isDSHRemoteError: true as const,
      code: 'method-not-found',
      details: {},
    })
  }

  async close(): Promise<void> {
    if (this.closed) return
    this.closed = true
    clearInterval(this.recentThreadsTimer)
    for (const stream of this.workspaceStreams) stream.close()
    for (const stream of this.controlStreams) stream.close()
    for (const stream of this.eventStreams.values()) stream.close()
    this.workspaceStreams.clear()
    this.controlStreams.clear()
    this.eventStreams.clear()
    const follows = [...this.follows]
    this.follows.clear()
    for (const follow of follows) {
      follow.queue.close()
      await follow.close?.().catch(() => undefined)
    }
    this.pendingApprovals.clear()
    this.pendingRequestIds.clear()
    // Switching virtual workspaces can leave the underlying peer connected.
    // Release drafts that are about to disappear from this in-memory catalog.
    await Promise.allSettled([...this.blankThreads].map(threadId =>
      this.client.request('thread/unsubscribe', { threadId })))
    this.pendingThreads.clear()
    this.blankThreads.clear()
    this.provisionalTitles.clear()
    this.selectedModels.clear()
    this.nextModels.clear()
    this.selectedPermissions.clear()
    this.lastConfirmedPermissions.clear()
    this.imageAttachments.clear()
    this.desktopFileReceipts.clear()
  }

  private async refreshCatalog(signal?: AbortSignal, force = false): Promise<CatalogState> {
    signal?.throwIfAborted()
    const fresh = this.catalog !== undefined && Date.now() - this.catalogLoadedAt < CODEX_CATALOG_CACHE_MS
    if (!force && fresh) return this.catalog!

    // A forced refresh follows an in-flight read (for example a mutation that
    // completed while the initial catalog was loading), then starts a fresh
    // read so the mutation is reflected in the snapshot.
    if (force && this.catalogPromise !== undefined) {
      try {
        await awaitWithAbort(this.catalogPromise, signal)
      } catch {
        signal?.throwIfAborted()
        // The pending read may have failed because the transport was
        // transiently unavailable. A forced mutation refresh still gets one
        // fresh attempt instead of inheriting that failure.
      }
    }
    const pending = this.catalogPromise
    if (!force && pending !== undefined) return awaitWithAbort(pending, signal)

    const current = loadCatalog(this.client, undefined, this.pendingThreads, this.blankThreads).then(loaded => {
      const catalog = this.withoutDeletedSessions(loaded)
      this.order.apply(catalog.workspaces)
      const previous = this.catalog
      if (this.selectedWorkspaceId !== undefined
        && !catalog.workspaces.some(workspace => workspace.workspaceId === this.selectedWorkspaceId)) {
        this.selectedWorkspaceId = undefined
      }
      for (const session of catalog.sessions) {
        if (displayTitle(session) !== null) this.provisionalTitles.delete(session.id)
      }
      this.catalog = catalog
      this.catalogLoadedAt = Date.now()
      // Session summaries and workspace membership come from the same scan.
      // Deliver membership to existing followers before returning new rows.
      this.publishWorkspaceBaseline(catalog)
      if (previous !== undefined) {
        const known = new Map(previous.sessions.map(session => [session.id, session]))
        for (const session of catalog.sessions) {
          const old = known.get(session.id)
          if (old === undefined) {
            this.events.emitRemoteEvent('api-session/added', [this.sessionSummary(session, {
              blank: this.blankThreads.has(session.nativeId),
              modelSelection: this.modelSelection(session.id, this.modelDirectory),
              asOfSeq: this.nextProjectionSeq(),
            })])
            continue
          }
          const title = this.displaySessionTitle(session)
          if (title !== this.displaySessionTitle(old)) this.publishListProjection(session.id, 'title', title, this.nextProjectionSeq())
          if (session.updatedAt > old.updatedAt) this.events.emitRemoteEvent('api-session/activity', [session.id, session.updatedAt])
          if (sessionRunning(session) !== sessionRunning(old)) {
            const goalActive = [...this.follows].some(follow => follow.sessionId === session.id && follow.goalActive === true)
            this.events.emitRemoteEvent('api-session/status', [session.id, sessionRunning(session) || goalActive])
          }
        }
      }
      return catalog
    })
    this.catalogPromise = current
    void current.finally(() => {
      if (this.catalogPromise === current) this.catalogPromise = undefined
    }).catch(() => undefined)
    return awaitWithAbort(current, signal)
  }

  private async currentCatalog(signal?: AbortSignal): Promise<CatalogState> {
    return this.refreshCatalog(signal)
  }

  private async checkRecentThreads(): Promise<void> {
    const catalog = this.catalog
    if (this.closed || catalog === undefined || !this.eventStreams.size
      || this.catalogPromise !== undefined || this.checkingRecentThreads) return
    this.checkingRecentThreads = true
    try {
      // Avoid paging through the whole catalog unless the recent page changed.
      const signal = AbortSignal.timeout(5_000)
      const pages = codexThreadPages(params => this.client.request('thread/list', params, signal))
      for await (const page of pages) {
        if (this.closed || this.catalog !== catalog || this.catalogPromise !== undefined) break
        const known = new Map(catalog.sessions.map(session => [session.nativeId, session]))
        const changed = page.some(thread => {
          const id = string(thread.id)
          if (id === undefined || this.deletedSessions.has(`codex:${id}`)) return false
          const old = known.get(id)
          if (old !== undefined) {
            const recent = projectCodexThread(thread)
            return recent !== undefined && (recent.updatedAt > old.updatedAt || displayTitle(recent) !== displayTitle(old)
              || sessionRunning(recent) !== sessionRunning(old))
          }
          const cwd = string(thread.cwd)
          return catalog.projects.some(project => thread.projectId === project.id
            || (cwd !== undefined && project.roots.some(root => containsPath(root.path, cwd))))
        })
        if (changed) await this.refreshCatalog(undefined, true)
        break
      }
    } catch {
      // A transient transport failure leaves the last confirmed catalog visible.
    } finally {
      this.checkingRecentThreads = false
    }
  }

  private models(signal?: AbortSignal): Promise<CodexModelDirectory> {
    if (this.modelDirectory !== undefined) return Promise.resolve(this.modelDirectory)
    this.modelDirectoryPromise ??= loadModelDirectory(this.client, signal)
      .then(directory => {
        this.modelDirectory = directory
        return directory
      })
      .finally(() => { this.modelDirectoryPromise = undefined })
    return this.modelDirectoryPromise
  }

  private modelSelection(sessionId: string, directory?: CodexModelDirectory): CodexModelSelection {
    const selected = this.nextModels.get(sessionId) ?? this.selectedModels.get(sessionId)
    if (selected !== undefined) return selected
    const session = this.catalog?.sessions.find(item => item.id === sessionId)
    if (session?.model !== undefined) {
      return {
        provider: CODEX_PROVIDER,
        model: session.model,
        ...(session.reasoningEffort === undefined ? {} : { reasoningEffort: session.reasoningEffort }),
      }
    }
    return directory?.default ?? modelSelection()
  }

  private permissionSelection(sessionId: string): CodexPermissionPreset | undefined {
    return this.selectedPermissions.get(sessionId)
  }

  private permissionsProjection(sessionId: string): unknown {
    return codexPermissionsProjection(this.permissionSelection(sessionId), this.messages, this.lastConfirmedPermissions.get(sessionId))
  }

  private setPermissionSelection(sessionId: string, preset: CodexPermissionPreset | undefined, lastConfirmed?: CodexPermissionPreset): void {
    if (preset === undefined) this.selectedPermissions.delete(sessionId)
    else this.selectedPermissions.set(sessionId, preset)
    if (lastConfirmed === undefined) this.lastConfirmedPermissions.delete(sessionId)
    else this.lastConfirmedPermissions.set(sessionId, lastConfirmed)
    this.historyCache.rememberReportedPermission(nativeThreadId(sessionId), preset ?? lastConfirmed)
    this.events.publishProjection(sessionId, 'permissions', this.permissionsProjection(sessionId), this.nextProjectionSeq())
  }

  private releasePermission(sessionId: string): void {
    this.setPermissionSelection(sessionId, undefined, this.historyCache.reportedPermission(nativeThreadId(sessionId)))
  }

  private async switchPermission(sessionId: string, preset: CodexPermissionPreset, signal: AbortSignal) {
    const threadId = nativeThreadId(sessionId)
    const result = await this.client.request('thread/resume', { threadId, permissionPreset: preset }, signal)
    const effective = codexPermissionPresetFromResponse(result)
    this.historyCache.invalidateThread(threadId)
    this.setPermissionSelection(sessionId, effective)
    return effective
  }

  private commandList(args: JsonRecord): unknown[] {
    nativeThreadId(requiredString(args.agentId, 'agentId'))
    return [...commandCatalog(this.commands, this.messages), { name: 'quota', description: '查看 Codex 周额度和重置时间' }]
  }

  private async executeCommand(args: JsonRecord, signal: AbortSignal): Promise<unknown> {
    const sessionId = requiredString(args.agentId, 'agentId')
    const threadId = nativeThreadId(sessionId)
    const t = this.messages
    const line = requiredString(args.line, 'command line')
    const command = line.trim() === '/quota'
      ? { name: 'quota', argument: '' } : parseCommand(line, this.commands, t)
    if (!command) return undefined
    const lists = [args.submittedAttachments, args.attachments, args.images].filter(value => value !== undefined)
    if (lists.length === 0 || !lists.every(Array.isArray)) throw new Error(t.invalidAttachments)
    const { name, argument } = command
    const commandId = `codex-${name}:${++this.commandSeq}`
    const emit = (type: string, data: JsonRecord) => {
      for (const follow of this.follows) {
        if (follow.sessionId === sessionId) this.live.pushEvent(follow, type, { commandId, ...data })
      }
    }
    emit('command/run', { name, source: { kind: 'user' } })
    let result: { kind: 'success' | 'error'; text: string }
    try {
      if (lists.some(list => list.length > 0)) result = { kind: 'error', text: t.attachments }
      else if (argument && name !== 'permission' && name !== 'goal') {
        result = { kind: 'error', text: `/${name} · ${t.noArguments}` }
      } else {
        result = await this.runCommand(sessionId, threadId, name, argument, signal, t)
      }
    } catch (error) {
      const code = error instanceof Error ? errorCode(error) : undefined
      const text = code === 'CODEX_THREAD_BUSY' || code === 'CODEX_TURN_OWNED' ? t.busy
        : code === 'METHOD_NOT_ALLOWED' || code === 'CODEX_GOALS_UNAVAILABLE' ? t.unsupported
        : `/${name} · ${t.unconfirmed}`
      result = { kind: 'error', text }
    }
    emit('command/done', result)
    return { commandId, result }
  }

  private async runCommand(sessionId: string, threadId: string, name: string, argument: string, signal: AbortSignal, t: CommandMessages) {
    const done = (text: string) => ({ kind: 'success' as const, text })
    const reject = (text: string) => ({ kind: 'error' as const, text })
    switch (name) {
      case 'quota': {
        const quota = await this.client.request('account/rateLimits/read', {}, signal).catch(() => undefined)
        signal.throwIfAborted()
        return done(formatCodexWeeklyQuota(quota))
      }
      case 'permission': {
        if (!argument) {
          await this.readHistoryPage(threadId, { maxMessages: 1 }, signal)
          return done(`${t.permissions}${t.colon}${permissionLabel(t, this.permissionSelection(sessionId))}`)
        }
        const requested = argument === '工作区内修改' ? 'workspace-write' : argument === '完全权限' ? 'danger-full-access' : argument
        if (!isCodexPermissionPreset(requested)) return reject(t.invalidPreset)
        const effective = await this.switchPermission(sessionId, requested, signal)
        if (effective !== requested) return reject(t.permissionFailed)
        return done(`${t.permissions}${t.colon}${permissionLabel(t, effective)}`)
      }
      case 'status': {
        const thread = record(record(await this.client.request('thread/read', { threadId, includeTurns: false }, signal)).thread)
        if (thread.id !== threadId) return reject(t.unconfirmed)
        const state = record(thread.status).type
        const label = state === 'active' ? t.running : state === 'idle' ? t.idle : state === 'notLoaded' ? t.notLoaded
          : state === 'systemError' ? t.systemError : t.unknown
        const model = this.modelSelection(sessionId, await this.models(signal))
        const permission = state === 'notLoaded' ? undefined : this.permissionSelection(sessionId)
        const selection = [model.model, model.reasoningEffort].filter(Boolean).join(' ')
        return done([`${t.state}${t.colon}${label}`, `${t.model}${t.colon}${selection}`,
          `${t.permissions}${t.colon}${permissionLabel(t, permission)}`].join(' · '))
      }
      case 'fork': {
        const fork = await this.forkSession({ sessionId }, signal)
        return fork.ok ? done(`${t.forked} ${fork.value.sessionId}`) : reject(t.unconfirmed)
      }
      case 'goal': return done(await goalCommand(this.client, threadId, argument, signal, t))
      case 'diff': return this.commands.diff
        ? done(formatDiff(await this.commands.diff(sessionId, signal), t)) : reject(t.unsupported)
      case 'skills': return done(formatSkills(await this.client.request('dsh/skills', { threadId }, signal), t))
      case 'review':
      case 'compact': {
        if (this.activeTurnId(threadId)) return reject(t.busy)
        if (!this.blankThreads.has(threadId) && !this.pendingThreads.has(threadId)) {
          await this.client.request('thread/resume', { threadId }, signal)
        }
        const method = name === 'review' ? 'review/start' : 'thread/compact/start'
        const result = record(await this.client.request(method, { threadId }, signal))
        if (result.started !== true) return reject(t.unconfirmed)
        if (name === 'review') {
          this.blankThreads.delete(threadId)
          this.historyCache.invalidateThread(threadId)
        }
        return done(name === 'review' ? t.reviewStarted : t.compactStarted)
      }
      default: return reject(t.unsupported)
    }
  }

  private sessionTitle(sessionId: string): string | null {
    const session = this.catalog?.sessions.find(item => item.id === sessionId)
    return session === undefined ? this.provisionalTitles.get(sessionId) ?? null : this.displaySessionTitle(session)
  }

  private displaySessionTitle(session: DisplaySession): string | null {
    return displayTitle(session) ?? this.provisionalTitles.get(session.id) ?? null
  }

  private rememberFirstPromptTitle(sessionId: string, input: JsonRecord[]): void {
    if (this.sessionTitle(sessionId) !== null) return
    const title = input.flatMap(part => part.type === 'text' && typeof part.text === 'string' ? [part.text] : [])
      .join(' ').replace(/\s+/gu, ' ').trim().slice(0, 160)
    if (!title) return
    if (this.provisionalTitles.size >= 128) this.provisionalTitles.delete(this.provisionalTitles.keys().next().value!)
    this.provisionalTitles.set(sessionId, title)
    this.publishListProjection(sessionId, 'title', title, this.nextProjectionSeq())
  }

  private publishListProjection(sessionId: string, key: 'title' | 'modelSelection', value: unknown, seq: number): void {
    this.events.publishProjection(sessionId, key, value, seq)
    if (this.controlStreams.size > 0 || !this.eventStreams.size) return
    // A reloading Desktop can reopen the list before its control subscription.
    // Use the native list-upsert event so an update in that gap survives.
    const session = this.catalog?.sessions.find(item => item.id === sessionId)
    if (session === undefined) return
    const active = [...this.follows].some(follow => follow.sessionId === sessionId && follow.stepOpen)
    this.events.emitRemoteEvent('api-session/added', [this.sessionSummary(active ? { ...session, status: 'running' } : session, {
      blank: this.blankThreads.has(session.nativeId),
      modelSelection: this.modelSelection(session.id, this.modelDirectory),
      asOfSeq: seq,
    })])
  }

  private async selectModel(request: JsonRecord, signal: AbortSignal): Promise<unknown> {
    const sessionId = requiredString(request.sessionId, 'sessionId')
    nativeThreadId(sessionId)
    const provider = requiredString(request.provider, 'provider')
    const model = requiredString(request.model, 'model')
    const reasoningEffort = string(request.reasoningEffort)
    const directory = await this.models(signal)
    const available = directory.models.get(model)
    if (provider !== CODEX_PROVIDER || available === undefined) {
      return failure('model-unavailable', 'The selected CodeX model is unavailable on this Host.')
    }
    const supportedEfforts = available.reasoning?.efforts.map(effort => effort.id) ?? []
    if (reasoningEffort !== undefined && !supportedEfforts.includes(reasoningEffort)) {
      return failure('model-unavailable', 'The selected reasoning effort is unavailable for this CodeX model.')
    }
    const selected: CodexModelSelection = {
      provider,
      model,
      ...(reasoningEffort === undefined ? {} : { reasoningEffort }),
    }
    this.nextModels.set(sessionId, selected)
    this.publishListProjection(sessionId, 'modelSelection', modelSelectionProjection(selected, this.selectedModels.get(sessionId)), this.nextProjectionSeq())
    return success({ selected })
  }

  private nextProjectionSeq(): number {
    const seq = Math.max(Date.now(), this.lastProjectionSeq + 1)
    this.lastProjectionSeq = seq
    return seq
  }

  private updateThreadName(threadId: string, name: string): void {
    const pending = this.pendingThreads.get(threadId)
    if (pending !== undefined) this.pendingThreads.set(threadId, { ...pending, name })
    if (this.catalog === undefined) return

    const threads = this.catalog.threads.map(thread => string(thread.id) === threadId ? { ...thread, name } : thread)
    const sessions = this.catalog.sessions.map(session => {
      if (session.nativeId !== threadId) return session
      const { title: _title, ...rest } = session
      return name.trim() === '' ? rest : { ...rest, title: name }
    })
    this.catalog = { ...this.catalog, threads, sessions }
  }

  private async sessionSummaries(signal?: AbortSignal): Promise<unknown[]> {
    const catalog = await this.refreshCatalog(signal)
    const directory = await this.models(signal).catch(() => undefined)
    const loaded = new Set(catalog.threads.filter(thread => record(thread.status).type === 'idle').map(thread => thread.id))
    return catalog.sessions.map(session => {
      const blank = this.blankThreads.has(session.nativeId)
      return this.sessionSummary(session, {
        blank,
        loaded: loaded.has(session.nativeId),
        modelSelection: this.modelSelection(session.id, directory),
      })
    })
  }

  private sessionSummary(
    session: DisplaySession,
    options: { blank: boolean; lastPromptAt?: number | null; loaded?: boolean; modelSelection: CodexModelSelection; asOfSeq?: number },
  ): unknown {
    const running = sessionRunning(session)
    return {
      sessionId: session.id,
      updatedAt: session.updatedAt,
      agentAvailable: options.blank || options.loaded === true || running,
      running,
      blank: options.blank,
      ...(session.cwd === undefined ? {} : { cwd: session.cwd }),
      projections: {
        kind: 'sequenced',
        asOfSeq: options.asOfSeq ?? 0,
        values: {
          title: this.displaySessionTitle(session),
          sessionListMetadata: { blank: options.blank, lastPromptAt: options.blank ? null : options.lastPromptAt ?? (session.updatedAt || null) },
          modelSelection: modelSelectionProjection(options.modelSelection, this.selectedModels.get(session.id)),
          permissions: this.permissionsProjection(session.id),
          imageLimits: codexImageLimitsProjection(),
          ...usageProjectionValues(this.usageStates.get(session.id)),
        },
      },
    }
  }

  private async searchSessions(request: JsonRecord, signal: AbortSignal): Promise<unknown> {
    const query = requiredString(request.query, 'query').trim()
    if (query.length === 0 || query.length > 500 || query.includes('\0')) {
      return failure('bad-request', 'The CodeX Session search query is invalid.')
    }
    const catalog = await this.currentCatalog(signal)
    const needle = query.toLocaleLowerCase()
    const matches = catalog.threads.flatMap(thread => {
      const session = projectCodexThread(thread)
      if (session === undefined) return []
      const candidates = [session.title, session.preview, session.cwd, session.nativeId]
        .filter((value): value is string => value !== undefined && value.length > 0)
      const snippet = candidates.find(value => value.toLocaleLowerCase().includes(needle))
      if (snippet === undefined) return []
      return [{ sessionId: session.id, snippet: truncateCodePoints(snippet, SESSION_SEARCH_SNIPPET_CODE_POINTS) }]
    })
    return success({
      items: matches.slice(0, SESSION_SEARCH_RESULT_LIMIT),
      hasMore: matches.length > SESSION_SEARCH_RESULT_LIMIT,
    })
  }

  private async createWorkspace(request: JsonRecord, signal: AbortSignal): Promise<unknown> {
    const path = string(request.path)
    if (path === undefined || path.trim() === '') return failure('bad-request', 'A CodeX working directory is required.')
    const catalog = await this.currentCatalog(signal)
    const existing = catalog.workspaces.find(item => item.path === path)
    if (existing !== undefined) return success({ workspace: nativeWorkspace(existing), created: false })
    if (!this.projectManagement) {
      return failure('workspace-not-found', 'The selected directory is not visible to CodeX Remote.')
    }
    signal.throwIfAborted()
    const workspaceId = await registerCodexWorkspace(this.client, path, signal)
    const updated = await this.refreshCatalog(signal, true)
    const workspace = updated.workspaces.find(item => item.workspaceId === workspaceId)
    if (workspace === undefined) {
      return failure('workspace-not-found', 'The Host registered the CodeX project, but it is not visible in the workspace catalog.')
    }
    signal.throwIfAborted()
    if (this.closed) throw new Error('The CodeX workspace is closed.')
    this.selectedWorkspaceId = workspaceId
    this.publishWorkspaceBaseline(updated)
    return success({ workspace: nativeWorkspace(workspace), created: true })
  }

  private async renameWorkspace(request: JsonRecord): Promise<unknown> {
    return failure('workspace-read-only', `CodeX virtual Workspace ${string(request.workspaceId) ?? ''} cannot be renamed.`)
  }

  private async moveWorkspace(request: JsonRecord, signal: AbortSignal) {
    const catalog = await this.currentCatalog(signal)
    const workspaceId = requiredString(request.workspaceId, 'workspaceId')
    const before = request.beforeWorkspaceId
    const current = nativeVisibleWorkspaces(catalog, this.selectedWorkspaceId).map(item => item.workspaceId)
    const workspaceIds = moveBefore(current, workspaceId, before)
    if (!workspaceIds) return failure('workspace/not-found', 'Unknown workspace or anchor.', { workspaceId: current.includes(workspaceId) && typeof before === 'string' ? before : workspaceId })
    if (workspaceIds === current) return success({ workspaceIds })
    signal.throwIfAborted()
    if (this.closed) throw new Error('The CodeX workspace is closed.')
    if (catalog.nativeProjects && this.projectManagement) {
      const projects = new Map(catalog.projects.map(project => [codexProjectWorkspaceId(project.id), project.id]))
      const projectId = projects.get(workspaceId)
      const beforeProjectId = typeof before === 'string' ? projects.get(before) : null
      if (!projectId || beforeProjectId === undefined) return failure('workspace/not-found', 'Unknown Codex project.', { workspaceId })
      await this.client.request('project/move', { projectId, beforeProjectId }, signal)
    }
    // A refresh may have completed while the Host was processing the move.
    const latest = this.catalog ?? catalog
    const ordered = moveBefore(latest.workspaces.map(item => item.workspaceId), workspaceId, before)
    if (!ordered || this.closed) return failure('workspace/not-found', 'The workspace selection changed.', { workspaceId })
    this.order.workspaceIds = catalog.nativeProjects && this.projectManagement ? undefined : ordered
    this.order.apply(latest.workspaces, ordered)
    const value = { workspaceIds: nativeVisibleWorkspaces(latest, this.selectedWorkspaceId).map(item => item.workspaceId) }
    for (const queue of this.workspaceStreams) queue.push({ type: 'order', ...value })
    return success(value)
  }

  private async moveSession(request: JsonRecord, signal: AbortSignal) {
    const catalog = await this.currentCatalog(signal)
    const workspaceId = requiredString(request.workspaceId, 'workspaceId')
    const sessionId = requiredString(request.sessionId, 'sessionId')
    const workspace = nativeVisibleWorkspaces(catalog, this.selectedWorkspaceId).find(item => item.workspaceId === workspaceId)
    if (!workspace) return failure('workspace/not-found', 'Unknown workspace.', { workspaceId })
    const sessionIds = moveBefore(workspace.sessionIds, sessionId, request.beforeSessionId)
    if (!sessionIds) return failure('workspace/move-invalid', 'Session or anchor is outside this workspace.', {
      workspaceId, sessionId, ...(typeof request.beforeSessionId === 'string' ? { beforeSessionId: request.beforeSessionId } : {}),
    })
    signal.throwIfAborted()
    if (this.closed) throw new Error('The CodeX workspace is closed.')
    if (sessionIds !== workspace.sessionIds) {
      this.order.sessions.set(workspaceId, sessionIds)
      workspace.sessionIds = sessionIds
      for (const queue of this.workspaceStreams) queue.push({ type: 'upsert', workspace: nativeWorkspace(workspace) })
    }
    return success({ workspace: nativeWorkspace(workspace) })
  }

  private selectedWorkspace(catalog: CatalogState): CodexVirtualWorkspaceView | undefined {
    return this.selectedWorkspaceId === undefined
      ? undefined
      : catalog.workspaces.find(item => item.workspaceId === this.selectedWorkspaceId)
  }

  private async describeHost(signal: AbortSignal): Promise<unknown> {
    const catalog = await this.currentCatalog(signal)
    const workspace = this.selectedWorkspace(catalog)
    const models = await this.models(signal).catch(() => undefined)
    return {
      version: 'CodeX Remote',
      cwd: workspace?.path ?? '',
      home: workspace?.path ?? '',
      provider: 'CodeX',
      ...(models === undefined ? {} : { model: models.default.model }),
      attachedSessions: catalog.sessions.length,
      canOpenPath: workspace !== undefined,
    }
  }

  private async listDirectory(request: JsonRecord, signal: AbortSignal): Promise<unknown> {
    const catalog = await this.currentCatalog(signal)
    const workspace = this.selectedWorkspace(catalog)
    if (workspace === undefined) return failure('workspace-not-found', 'The CodeX virtual Workspace was not found.')
    const path = string(request.path) ?? workspace.path
    if (!containsPath(workspace.path, path)) {
      return failure('workspace-not-found', 'The selected directory is outside the current CodeX virtual Workspace.')
    }
    const listing = record(await this.client.request('dsh/directoryList', { path }, signal))
    if (!isCodexDirectoryListing(listing)) {
      return failure('internal', 'CodeX Remote returned an invalid directory listing.')
    }
    const listedPaths = [
      listing.path,
      listing.home,
      ...listing.crumbs.map(item => item.path),
      ...listing.entries.map(item => item.path),
    ]
    if (listedPaths.some(path => !containsPath(workspace.path, path))) {
      return failure('internal', 'CodeX Remote returned a directory outside the current Workspace.')
    }
    return success(listing)
  }

  private async archiveSession(request: JsonRecord, signal: AbortSignal): Promise<unknown> {
    const sessionId = requiredString(request.sessionId, 'sessionId')
    const threadId = nativeThreadId(sessionId)
    await this.client.request('thread/archive', { threadId }, signal)
    this.desktopFileReceipts.clear(sessionId)
    this.pendingThreads.delete(threadId)
    this.blankThreads.delete(threadId)
    this.selectedPermissions.delete(sessionId)
    this.lastConfirmedPermissions.delete(sessionId)
    this.historyCache.removeThread(threadId)
    await this.refreshCatalog(signal, true)
    return success({ archivedSessionIds: [sessionId] })
  }

  async deleteSession(sessionId: string, signal: AbortSignal): Promise<{ deleted: true }> {
    const threadId = nativeThreadId(sessionId)
    const catalog = await this.currentCatalog(signal)
    if (!nativeVisibleWorkspaces(catalog, this.selectedWorkspaceId).some(workspace => workspace.sessionIds.includes(sessionId))) {
      throw new Error('This CodeX session is no longer in the current host catalog.')
    }
    const response = record(await this.client.request('thread/delete', { threadId }, signal))
    if (response.deleted !== true) throw new Error('CodeX did not confirm the deletion.')
    this.forgetDeletedSession(sessionId)
    return { deleted: true }
  }

  private forgetDeletedSession(sessionId: string): void {
    if (this.deletedSessions.has(sessionId)) return
    this.deletedSessions.add(sessionId)
    this.provisionalTitles.delete(sessionId)
    this.nextModels.delete(sessionId)
    const threadId = nativeThreadId(sessionId)
    this.pendingThreads.delete(threadId)
    this.blankThreads.delete(threadId)
    this.historyCache.removeThread(threadId)
    if (this.lastOpenedSessionId === sessionId) this.lastOpenedSessionId = undefined
    for (const [workspaceId, opened] of this.openedWorkspaceSessions) {
      if (opened === sessionId) this.openedWorkspaceSessions.delete(workspaceId)
    }
    for (const follow of [...this.follows]) {
      if (follow.sessionId !== sessionId) continue
      this.live.closeFollowAfterRemoteStreamClosed(follow)
      void follow.close?.().catch(() => undefined)
    }
    this.events.emitRemoteEvent('api-session/removed', [sessionId])
    if (this.catalog !== undefined) {
      this.catalog = this.withoutDeletedSessions(this.catalog)
      this.publishWorkspaceBaseline(this.catalog)
    }
  }

  private withoutDeletedSessions(catalog: CatalogState): CatalogState {
    if (!this.deletedSessions.size) return catalog
    return {
      ...catalog,
      threads: catalog.threads.filter(thread => !this.deletedSessions.has(`codex:${thread.id}`)),
      sessions: catalog.sessions.filter(session => !this.deletedSessions.has(session.id)),
      workspaces: catalog.workspaces.map(workspace => {
        const sessionIds = workspace.sessionIds.filter(id => !this.deletedSessions.has(id))
        return sessionIds.length === workspace.sessionIds.length ? workspace : { ...workspace, sessionIds, sessionCount: sessionIds.length }
      }),
    }
  }

  private async createSession(request: JsonRecord, signal: AbortSignal): Promise<unknown> {
    const catalog = await this.currentCatalog(signal)
    const workspaceId = string(request.workspaceId) ?? this.selectedWorkspaceId
    const workspace = workspaceId === undefined ? undefined : catalog.workspaces.find(item => item.workspaceId === workspaceId)
    const cwd = string(request.cwd)
      ?? workspace?.path
    if (cwd === undefined || (workspaceId !== undefined && workspace === undefined)) {
      return failure('workspace-not-found', 'The CodeX virtual Workspace was not found.')
    }
    if (workspace !== undefined && !containsPath(workspace.path, cwd)) {
      return failure('workspace-not-found', 'The selected directory is outside the current CodeX virtual Workspace.')
    }
    const reusableSessionId = string(request.sessionId)
    if (reusableSessionId !== undefined && workspace?.sessionIds.includes(reusableSessionId)
      && this.blankThreads.has(nativeThreadId(reusableSessionId))
      && catalog.sessions.some(session => session.id === reusableSessionId && session.cwd === cwd)) {
      return success({ sessionId: reusableSessionId })
    }
    const project = catalog.projects.find(item => codexProjectWorkspaceId(item.id) === workspaceId)
    const directory = await this.models(signal)
    const selection = directory.default
    const requestedPreset = CODEX_DEFAULT_PERMISSION
    const result = record(await this.client.request('thread/start', {
      cwd,
      ...(project === undefined || project.derived === true ? {} : { projectId: project.id }),
      model: selection.model,
      permissionPreset: requestedPreset,
    }, signal))
    const permissionPreset = codexPermissionPresetFromResponse(result)
    const thread = { ...record(result.thread), cwd, turns: array(record(result.thread).turns),
      ...(project === undefined ? {} : { projectId: project.id }),
    }
    const projected = projectCodexThread(thread)
    if (projected === undefined) return failure('internal', 'CodeX returned an invalid Thread.')
    this.pendingThreads.set(projected.nativeId, thread)
    this.blankThreads.add(projected.nativeId)
    this.selectedModels.set(projected.id, selection)
    if (permissionPreset !== undefined) this.selectedPermissions.set(projected.id, permissionPreset)
    const current = this.catalog ?? catalog
    const chosen = current.workspaces.find(item => item.workspaceId === workspace?.workspaceId)
    if (chosen !== undefined) {
      const attached = { ...chosen, sessionIds: [...chosen.sessionIds] }
      addSessionToWorkspace(attached, projected)
      this.catalog = {
        ...current,
        threads: [thread, ...current.threads.filter(item => item.id !== projected.nativeId)],
        sessions: [projected, ...current.sessions.filter(item => item.id !== projected.id)],
        workspaces: current.workspaces.map(item => item === chosen ? attached : item),
      }
      this.publishWorkspaceBaseline(this.catalog)
    }
    // A new Thread is not materialized in the upstream index until its first
    // user message. Do not make the create response wait for a full
    // project/thread rescan that cannot observe the new Thread yet. The
    // pending thread is retained locally and the baseline catches up in the
    // background while the composer can send the first prompt immediately.
    void this.refreshAndPublishWorkspaces(true).catch(() => undefined)
    const seq = this.nextProjectionSeq()
    this.events.emitRemoteEvent('api-session/added', [this.sessionSummary(projected, {
      blank: true,
      modelSelection: selection,
      asOfSeq: seq,
    })])
    this.events.publishProjection(projected.id, 'title', displayTitle(projected), seq)
    return success({ sessionId: projected.id })
  }

  private async forkSession(request: JsonRecord, signal: AbortSignal) {
    const sessionId = requiredString(request.sessionId, 'sessionId')
    const result = record(await this.client.request('thread/fork', {
      threadId: nativeThreadId(sessionId),
    }, signal))
    const permissionPreset = codexPermissionPresetFromResponse(result)
    const projected = projectCodexThread(record(result.thread))
    if (projected === undefined) return failure('internal', 'CodeX returned an invalid forked Thread.')
    this.selectedModels.set(projected.id, this.modelSelection(sessionId, await this.models(signal)))
    this.setPermissionSelection(projected.id, permissionPreset)
    await this.refreshAndPublishWorkspaces(true)
    const seq = this.nextProjectionSeq()
    this.events.publishProjection(projected.id, 'title', displayTitle(projected), seq)
    return success({ sessionId: projected.id })
  }

  private async prompt(request: JsonRecord, signal: AbortSignal): Promise<unknown> {
    const sessionId = requiredString(request.sessionId, 'sessionId')
    const receipts = this.desktopFileReceipts.resolve(sessionId, request.content)
    const input = codexPromptInput(receipts.content)
    if (input === undefined) return failure('attachment-error', 'CodeX requires supported images or a current upload receipt from this session.')
    const threadId = nativeThreadId(sessionId)
    const wantsSteer = request.mode === 'steer'
    let steerTurnId: string | undefined
    if (wantsSteer) {
      // The Desktop composer can still report running while its history
      // subscription is being rebuilt. Verify the Host before sending.
      const { turnId, status } = await this.turnForCommand(threadId, signal)
      steerTurnId = turnId
      if (steerTurnId === undefined && status !== 'idle' && status !== 'notLoaded') {
        return failure('steer-unavailable', 'The CodeX Host could not confirm a turn to steer.')
      }
    }
    // Session follow/history normally hydrates this selection before the
    // composer can send. Reuse that state (and the selection captured by
    // session/create) instead of cold-loading the whole model catalog on the
    // first prompt. Only an entirely cold prompt needs model/list.
    const knownSelection = this.nextModels.get(sessionId) ?? this.selectedModels.get(sessionId)
      ?? (() => {
        const session = this.catalog?.sessions.find(item => item.id === sessionId)
        return session?.model === undefined ? undefined : {
          provider: CODEX_PROVIDER,
          model: session.model,
          ...(session.reasoningEffort === undefined ? {} : { reasoningEffort: session.reasoningEffort }),
        }
      })()
    const selection = knownSelection ?? this.modelSelection(sessionId, await this.models(signal))
    const isFreshBlankThread = this.blankThreads.has(threadId)
    if (!isFreshBlankThread && steerTurnId === undefined) {
      const resumeResult = await this.client.request('thread/resume', {
        threadId,
        model: selection.model,
      }, signal)
      // An already-loaded thread can return only its metadata. A reported
      // policy supersedes the display cache, even when it has no matching preset.
      const settings = record(resumeResult)
      if (['approvalPolicy', 'sandbox', 'sandboxPolicy', 'threadSettings'].some(key => Object.hasOwn(settings, key))) {
        this.setPermissionSelection(sessionId, codexPermissionPresetFromResponse(settings))
      }
    }
    if (!receipts.consume()) {
      return failure('attachment-error', 'A CodeX upload was already submitted. Select the attachment again.')
    }
    if (steerTurnId !== undefined) {
      await this.live.steer(sessionId, steerTurnId, input, string(request.requestId), signal)
    } else {
      const requestId = string(request.requestId)
      this.pendingRequestIds.set(sessionId, requestId ?? '')
      const result = record(await this.client.request('turn/start', {
        threadId,
        input,
        ...codexModelParams(selection),
      }, signal))
      const turnId = string(record(result.turn).id)
      if (requestId && turnId !== undefined) this.historyCache.rememberPrompt({ threadId, turnId, requestId })
    }
    this.blankThreads.delete(threadId)
    if (isFreshBlankThread && steerTurnId === undefined) this.rememberFirstPromptTitle(sessionId, input)
    this.historyCache.invalidateThread(threadId)
    return success({ accepted: true })
  }

  private async attachment(request: JsonRecord, signal: AbortSignal): Promise<unknown> {
    const sessionId = requiredString(request.sessionId, 'sessionId')
    // 0.2.2 sends the full ImageAttachmentRef; older clients send only its id.
    const attachmentId = string(request.attachmentId) ?? string(record(request.attachment).attachmentId)
    if (attachmentId === undefined) {
      return failure('attachment-error', 'The CodeX image is not available in this virtual Session.', { reason: 'invalid' })
    }
    if (!attachmentId.startsWith(CODEX_IMAGE_ATTACHMENT_PREFIX)) {
      return failure('attachment-error', 'The CodeX image is not available in this virtual Session.', { reason: 'not-referenced' })
    }
    nativeThreadId(sessionId)
    const cached = this.imageAttachments.get(attachmentId)
    if (cached?.sessionId === sessionId) return success({ attachment: cached.attachment, data: cached.data })

    await this.hydrateImageAttachments(sessionId, signal)
    const hydrated = this.imageAttachments.get(attachmentId)
    return hydrated?.sessionId === sessionId
      ? success({ attachment: hydrated.attachment, data: hydrated.data })
      : failure('attachment-error', 'The CodeX image is not available in this virtual Session.', { reason: 'not-referenced' })
  }

  private async hydrateImageAttachments(sessionId: string, signal: AbortSignal): Promise<void> {
    const threadId = nativeThreadId(sessionId)
    const result = record(await this.client.request('thread/read', { threadId, includeTurns: true }, signal))
    const thread = record(result.thread)
    if (string(thread.id) !== threadId) throw new Error('CodeX returned an invalid Thread history.')
    this.cacheHistoryImages(projectCodexNativeHistory(thread, sessionId, 'legacy',
      images => this.live.cacheImageBlocks(sessionId, images)))
  }

  private async cancel(request: JsonRecord, signal: AbortSignal): Promise<unknown> {
    const sessionId = requiredString(request.sessionId, 'sessionId')
    const threadId = nativeThreadId(sessionId)
    let turnId = this.activeTurnId(threadId)
    if (turnId === undefined) {
      this.historyCache.invalidateThread(threadId)
      turnId = (await this.readHistoryPage(threadId, { maxMessages: 1 }, signal, false)).activeTurnId
      if (!turnId) {
        const response = record(await this.client.request('thread/read', { threadId, includeTurns: false }, signal))
        const thread = record(response.thread)
        const status = thread.id === threadId ? string(record(thread.status).type) : undefined
        if (status === 'idle' || status === 'notLoaded') return success({ accepted: true })
        return failure('cancel-unavailable', 'The CodeX Host could not confirm a turn to interrupt.')
      }
    }
    signal.throwIfAborted()
    await this.client.request('turn/interrupt', { threadId, turnId }, signal)
    this.historyCache.invalidateThread(threadId)
    return success({ accepted: true })
  }

  private async renameSession(request: JsonRecord, signal: AbortSignal): Promise<unknown> {
    const sessionId = requiredString(request.sessionId, 'sessionId')
    const title = requiredString(request.title, 'title')
    await this.client.request('thread/name/set', { threadId: nativeThreadId(sessionId), name: title }, signal)
    const seq = this.nextProjectionSeq()
    this.updateThreadName(nativeThreadId(sessionId), title)
    this.publishListProjection(sessionId, 'title', title, seq)
    await this.refreshAndPublishWorkspaces(true)
    return success({ title, seq })
  }

  private async sessionProjections(request: JsonRecord, signal: AbortSignal): Promise<unknown> {
    const sessionId = requiredString(request.sessionId, 'sessionId')
    let catalog = await this.currentCatalog(signal)
    if (!catalog.sessions.some(item => item.id === sessionId) && this.catalogPromise) {
      catalog = await awaitWithAbort(this.catalogPromise, signal)
    }
    const session = catalog.sessions.find(item => item.id === sessionId)
    if (session === undefined) return success(null)
    const threadId = nativeThreadId(sessionId)
    const cachedCursor = this.historyCache.getFreshTailCursor(threadId, this.sessionGeneration, session.updatedAt)
    const cursor = cachedCursor ?? (await this.readHistoryPage(threadId, { maxMessages: 1 }, signal)).cursor
    const directory = await this.models(signal).catch(() => undefined)
    return success(record(this.sessionSummary(session, {
      blank: cursor < 0,
      modelSelection: this.modelSelection(sessionId, directory),
      lastPromptAt: session.updatedAt || null,
      asOfSeq: cursor + this.historyCache.journalOffset(threadId),
    })).projections)
  }

  private async sessionPage(request: JsonRecord, signal: AbortSignal): Promise<unknown> {
    const sessionId = sessionIdFromAddress(record(request.address))
    try {
      const page = await this.readJournalPage(nativeThreadId(sessionId), {
        beforeSeq: optionalNonNegativeInteger(request.beforeSeq),
        throughSeq: optionalInteger(request.throughSeq),
        maxMessages: optionalPositiveInteger(request.limit) ?? optionalPositiveInteger(request.maxMessages),
        turnWindow: normalizeVirtualHistoryTurnWindow(request.turnWindow),
      }, signal)
      return success({ records: page.records, hasMore: page.hasMore, cursor: page.cursor })
    } catch (error) {
      if (error instanceof VirtualHistoryResponseTooLargeError) {
        return failure('response-too-large', error.message, { actualBytes: error.actualBytes, maxBytes: error.maxBytes })
      }
      throw error
    }
  }

  private activeTurnId(threadId: string): string | undefined {
    for (const follow of this.follows) {
      if (follow.threadId === threadId && follow.stepOpen && follow.activeTurnId !== undefined) return follow.activeTurnId
    }
    return undefined
  }

  private async turnForCommand(threadId: string, signal: AbortSignal): Promise<{ turnId?: string; status?: string }> {
    const turnId = this.activeTurnId(threadId)
    if (turnId !== undefined) return { turnId }
    const metadata = record(await this.client.request('thread/read', { threadId, includeTurns: false }, signal))
    const thread = record(metadata.thread)
    const status = thread.id === threadId ? string(record(thread.status).type) : undefined
    if (status !== 'active') return { status }
    const page = await this.requestHistory({ threadId, maxMessages: 1 }, signal)
    return { status, turnId: isCodexNativeHistoryPage(page, `codex:${threadId}`) ? page.activeTurnId : undefined }
  }

  private async readJournalPage(
    threadId: string,
    page: { beforeSeq?: number; throughSeq?: number; maxMessages?: number; turnWindow?: VirtualHistoryTurnWindow },
    signal?: AbortSignal,
  ): Promise<CodexNativeHistoryPage> {
    const offset = this.historyCache.journalOffset(threadId)
    const result = await this.readHistoryPage(threadId, {
      ...page,
      beforeSeq: page.beforeSeq === undefined ? undefined : Math.max(0, page.beforeSeq - offset),
      throughSeq: page.throughSeq === undefined ? undefined : Math.max(-1, page.throughSeq - offset),
    }, signal)
    return shiftHistoryPage(result, offset)
  }

  private async readHistoryPage(
    threadId: string,
    page: { beforeSeq?: number; throughSeq?: number; maxMessages?: number; turnWindow?: VirtualHistoryTurnWindow },
    signal?: AbortSignal,
    allowStale = true,
  ): Promise<CodexNativeHistoryPage> {
    signal?.throwIfAborted()
    const sessionGeneration = this.sessionGeneration
    const turnWindow = normalizeVirtualHistoryTurnWindow(page.turnWindow)
    const boundedPage = {
      beforeSeq: page.beforeSeq,
      throughSeq: page.throughSeq,
      maxMessages: boundedCodexHistoryPageSize(page.maxMessages),
      ...(turnWindow === undefined ? {} : { turnWindow }),
    }
    const knownUpdatedAt = this.catalog?.sessions.find(item => item.id === `codex:${threadId}`)?.updatedAt
    if (!this.blankThreads.has(threadId)) {
      const cached = this.historyCache.getFreshPage(threadId, sessionGeneration, boundedPage, knownUpdatedAt)
      if (cached !== undefined) {
        this.applyHistoryMetadata(threadId, cached, page.beforeSeq === undefined && page.throughSeq === undefined)
        return this.reconcileHistoryPrompts(threadId, cached)
      }
    }
    const resolved = await this.historyCache.runSingleFlightPage(
      threadId,
      sessionGeneration,
      boundedPage,
      signal,
      async sharedSignal => {
        const readEpoch = this.historyCache.beginReadEpoch()
        let value: unknown
        try {
          const requestParams = {
            threadId,
            ...(boundedPage.beforeSeq === undefined ? {} : { beforeSeq: boundedPage.beforeSeq }),
            ...(boundedPage.throughSeq === undefined ? {} : { throughSeq: boundedPage.throughSeq }),
            ...(boundedPage.maxMessages === undefined ? {} : { maxMessages: boundedPage.maxMessages }),
          }
          try {
            value = record(await this.requestHistory({
              ...requestParams,
              ...(boundedPage.turnWindow === undefined ? {} : { turnWindow: boundedPage.turnWindow }),
            }, sharedSignal))
          } catch (turnWindowError) {
            if (
              boundedPage.turnWindow !== undefined
              && turnWindowError instanceof Error
              && errorCode(turnWindowError) === 'INVALID_MESSAGE'
            ) {
              value = record(await this.requestHistory({
                ...requestParams,
                maxMessages: boundedPage.maxMessages ?? VIRTUAL_HISTORY_MAX_MESSAGES,
              }, sharedSignal))
            } else {
              throw turnWindowError
            }
          }
        } catch (error) {
          if (!isLegacySessionHistoryUnsupported(error)) {
            if (allowStale && !sharedSignal.aborted && !(error instanceof Error && errorCode(error) === 'RESPONSE_TOO_LARGE')) {
              const stale = this.historyCache.getStalePage(threadId, sessionGeneration, boundedPage)
              if (stale !== undefined) return stale
            }
            throw error
          }
          let thread: JsonRecord
          try {
            const result = record(await this.client.request('thread/read', { threadId, includeTurns: true }, sharedSignal))
            thread = record(result.thread)
          } catch (historyError) {
            // A Host old enough to lack paginated history cannot read a Thread that
            // current Codex has not materialized yet. Only a Thread this client just
            // created is known blank, and only an upstream rejection (not a timeout
            // or disconnect) may be projected as its empty baseline.
            const code = historyError instanceof Error ? errorCode(historyError) : undefined
            if (!this.blankThreads.has(threadId) || code !== 'CODEX_UPSTREAM_ERROR') {
              if (allowStale && !sharedSignal.aborted) {
                const stale = this.historyCache.getStalePage(threadId, sessionGeneration, boundedPage)
                if (stale !== undefined) return stale
              }
              throw historyError
            }
            thread = { id: threadId, turns: [] }
          }
          if (string(thread.id) !== threadId) throw new Error('CodeX returned an invalid Thread history.')
          value = paginateCodexNativeHistory(
            projectCodexNativeHistory(thread, `codex:${threadId}`, sessionGeneration),
            {
              beforeSeq: page.beforeSeq,
              throughSeq: page.throughSeq,
              maxMessages: boundedPage.maxMessages,
              turnWindow: boundedPage.turnWindow,
            },
          )
        }
        value = adaptCodexHistoryPage(value, sessionGeneration)
        if (!isCodexNativeHistoryPage(value, `codex:${threadId}`)) {
          throw new Error('CodeX Remote returned an invalid paginated History.')
        }
        const bounded = enforceCodexHistoryPageBudget(value, {
          maxMessages: boundedPage.maxMessages,
          turnWindow: boundedPage.turnWindow,
        })
        sharedSignal.throwIfAborted()
        if (!this.blankThreads.has(threadId)) {
          this.historyCache.setPage(threadId, sessionGeneration, boundedPage, bounded, knownUpdatedAt, readEpoch)
        }
        return bounded
      },
    )
    this.applyHistoryMetadata(threadId, resolved, page.beforeSeq === undefined && page.throughSeq === undefined)
    return this.reconcileHistoryPrompts(threadId, resolved)
  }

  private reconcileHistoryPrompts(threadId: string, page: CodexNativeHistoryPage): CodexNativeHistoryPage {
    let requestId: string | undefined
    let changed = false
    const records = page.records.map(entry => {
      const { type, data } = entry.event
      if (type === 'turn/start') {
        const turnId = string(record(data).nativeTurnId)
        requestId = turnId === undefined ? undefined : this.historyCache.promptRequestId(threadId, turnId)
        return entry
      }
      if (type === 'turn/end') requestId = undefined
      if (type !== 'user/message') return entry
      const message = record(data)
      const itemId = string(message.id)
      const itemRequestId = itemId === undefined ? undefined : this.historyCache.promptItemRequestId(threadId, itemId)
      const rpcId = itemRequestId ?? requestId
      requestId = undefined
      const source = record(message.source)
      if (rpcId === undefined || source.kind !== 'user' || source.rpcId !== undefined) return entry
      changed = true
      return { ...entry, event: { ...entry.event, data: { ...message, source: { ...source, rpcId } } } }
    })
    return changed ? { ...page, records } : page
  }

  private async requestHistory(params: JsonRecord, signal: AbortSignal): Promise<unknown> {
    for (let attempt = 0; ; attempt += 1) {
      try {
        return await this.client.request('dsh/sessionHistory', params, signal)
      } catch (error) {
        if (attempt >= 3 || !(error instanceof Error) || errorCode(error) !== 'RATE_LIMITED') throw error
        await delay(250 * 2 ** attempt, undefined, { signal })
      }
    }
  }

  private applyHistoryMetadata(threadId: string, value: CodexNativeHistoryPage, latest: boolean): void {
    const historyModel = string(value.header.model)
    if (latest && historyModel !== undefined) {
      this.selectedModels.set(`codex:${threadId}`, {
        provider: CODEX_PROVIDER,
        model: historyModel,
        ...(string(value.header.reasoningEffort) === undefined ? {} : { reasoningEffort: string(value.header.reasoningEffort) }),
      })
    }
    if (latest && Object.hasOwn(value, 'permissionPreset')) {
      const preset = value.permissionPreset
      const last = value.lastConfirmedPermissionPreset
      this.setPermissionSelection(`codex:${threadId}`,
        typeof preset === 'string' && isCodexPermissionPreset(preset) ? preset : undefined,
        preset === null ? (typeof last === 'string' && isCodexPermissionPreset(last)
          ? last : this.historyCache.reportedPermission(threadId)) : undefined)
    }
    this.cacheHistoryImages(value)
  }

  private cacheHistoryImages(history: CodexNativeHistoryPage | CodexNativeHistory): void {
    const sessionId = history.header.id
    const entries = 'entries' in history ? history.entries : history.records
    for (const entry of entries) this.live.cacheImageBlocks(sessionId, entry.event.data)
  }

  private async sessionHistory(request: JsonRecord, signal: AbortSignal): Promise<unknown> {
    const sessionId = requiredString(request.sessionId, 'sessionId')
    const beforeSeq = optionalNonNegativeInteger(request.beforeSeq)
    let history: CodexNativeHistoryPage
    try {
      history = await this.readJournalPage(nativeThreadId(sessionId), {
        beforeSeq,
        throughSeq: optionalInteger(request.throughSeq),
        maxMessages: optionalPositiveInteger(request.maxMessages) ?? optionalPositiveInteger(request.limit),
        turnWindow: normalizeVirtualHistoryTurnWindow(request.turnWindow),
      }, signal)
    } catch (error) {
      if (error instanceof VirtualHistoryResponseTooLargeError) {
        return failure('response-too-large', error.message, { actualBytes: error.actualBytes, maxBytes: error.maxBytes })
      }
      throw error
    }
    const directory = await this.models(signal).catch(() => undefined)
    if (beforeSeq === undefined) {
      signal.throwIfAborted()
      if (this.closed) throw new Error('The CodeX virtual Harness is closed.')
      this.rememberOpenedSession(sessionId)
    }
    return success({
      events: history.records.map(entry => ({
        event: entry.event,
        ...(entry.view === undefined ? {} : { view: entry.view }),
      })),
      hasMore: history.hasMore,
      ...(beforeSeq !== undefined ? {} : {
        projections: {
          asOfSeq: history.cursor,
          values: {
            title: this.sessionTitle(sessionId) ?? history.header.title ?? null,
            sessionListMetadata: { blank: history.cursor < 0, lastPromptAt: null },
            modelSelection: modelSelectionProjection(this.modelSelection(sessionId, directory), this.selectedModels.get(sessionId)),
            permissions: this.permissionsProjection(sessionId),
            imageLimits: codexImageLimitsProjection(),
            ...usageProjectionValues(this.usageStates.get(sessionId)),
          },
        },
      }),
    })
  }

  private async refreshAndPublishWorkspaces(force = false): Promise<void> {
    await this.refreshCatalog(undefined, force).catch(() => undefined)
  }

  private publishWorkspaceBaseline(catalog: CatalogState): void {
    this.cachedWorkspaceBaseline = nativeWorkspaceBaseline(catalog, this.selectedWorkspaceId)
    // Catalog timestamps are activity hints. Native upserts compare Workspace
    // mutation timestamps, so they may discard current membership after a rescan.
    const frame = { type: 'replace', value: this.cachedWorkspaceBaseline }
    for (const queue of this.workspaceStreams) queue.push(frame)
  }
}

function awaitWithAbort<T>(promise: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (signal === undefined) return promise
  signal.throwIfAborted()
  return new Promise<T>((resolve, reject) => {
    const onAbort = () => reject(signal.reason)
    signal.addEventListener('abort', onAbort, { once: true })
    promise.then(
      value => { signal.removeEventListener('abort', onAbort); resolve(value) },
      error => { signal.removeEventListener('abort', onAbort); reject(error) },
    )
  })
}

// Keep existing Host and Client imports stable.
export { codexProjectWorkspaceId, discoverCodexVirtualWorkspaces } from './virtual-catalog.js'

export type { CodexVirtualWorkspaceView } from './virtual-catalog.js'

export { paginateCodexNativeHistory, projectCodexNativeHistory } from './virtual-history.js'

export type { CodexNativeHistory, CodexNativeHistoryPage } from './virtual-history.js'
