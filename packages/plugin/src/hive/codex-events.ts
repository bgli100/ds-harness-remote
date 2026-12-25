import { array, record, string, type JsonRecord } from '../virtual-harness-core.js'
import type { ProjectedNativeEvent } from '../codex/virtual-history.js'

const limit = 8 * 1024
export const maxGoImageBytes = 2 * 1024 * 1024

export function goCodexImages(content: unknown) {
  return array(content).map(record).flatMap(block => {
    const attachment = record(block.attachment)
    const id = string(attachment.attachmentId)
    if (block.type !== 'image' || !id ||
      (typeof attachment.bytes === 'number' && attachment.bytes > maxGoImageBytes)) return []
    return [{ id, mediaType: attachment.mediaType, width: attachment.width, height: attachment.height, name: attachment.name }]
  })
}

// Only project the conversation records already authorized by the Codex domain.
export function goCodexEvent(event: ProjectedNativeEvent): JsonRecord | undefined {
  const data = record(event.data)
  const message = record(data.message)
  const view = event.view?.view
  if (event.type === 'user/message') {
    const id = string(data.id)
    const text = array(data.content).map(record).filter(block => block.type === 'text')
      .map(block => string(block.text) ?? '').join('')
    const images = goCodexImages(data.content)
    if (id && (text || images.length)) return { type: 'user.message', id, anchor: id, source: 'user', text,
      blocks: [], ...(images.length ? { images } : {}) }
  }
  if (event.type === 'assistant/message') {
    const id = string(message.id)
    const blocks = array(message.content).map(record).flatMap(block => {
      const text = block.type === 'reasoning' ? string(data.codexReasoningSummary) : string(block.text)
      return text && (block.type === 'text' || block.type === 'reasoning')
        ? [{ type: block.type, text }] : []
    })
    const images = goCodexImages(message.content)
    if (id && (blocks.length || images.length)) return { type: 'assistant.message', canonical: true, attemptId: id, anchor: id,
      blocks, ...(images.length ? { images } : {}), model: string(record(message.source).model) }
  }
  if (event.type === 'tool/call') {
    const callId = string(data.callId)
    if (!callId) return undefined
    const args = string(data.arguments)
    // The phone parses argsJson; oversized values remain a bounded summary.
    const argsJson = args && args.length > limit ? JSON.stringify({ summary: args.slice(0, limit) }) : args
    return { type: 'tool.call', callId, name: string(data.name) ?? 'codex.tool', argsJson,
      presentation: view && { card: view.card, title: view.title, kind: view.kind, cwd: view.cwd,
        locations: array(view.locations).slice(0, 40).map(location => ({ path: string(record(location).path) })) } }
  }
  if (event.type === 'tool/result') {
    const result = array(message.content).map(record).find(block => block.type === 'tool-result')
    const callId = string(result?.toolCallId) ?? string(data.callId) ?? string(record(message.source).callId)
    if (!callId) return undefined
    const text = array(result?.content ?? message.content).map(record)
      .filter(block => block.type === 'text').map(block => string(block.text) ?? '').join('\n').slice(-limit)
    const isError = result?.isError === true || message.isError === true || data.isError === true
    const images = goCodexImages(result?.content)
    return { type: 'tool.result', callId, text, isError, ...(images.length ? { images } : {}),
      presentation: view && { card: view.card, title: view.title, exitCode: view.exitCode, signal: view.signal } }
  }
  return undefined
}
