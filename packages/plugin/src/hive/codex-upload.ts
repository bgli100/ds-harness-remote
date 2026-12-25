import { randomUUID } from 'node:crypto'
import { isCanonicalBase64 } from '../codex/codex-image-codec.js'
import { WORKSPACE_UPLOAD_BYTES } from '../workspace-upload.js'

export const goFileChunkBytes = 2 * 1024 * 1024
const ttl = 120_000

type Upload = { key: string; name: string; parts: Buffer[]; bytes: number; touched: number }

// DSH Go sends the total implicitly on its final chunk. The Workspace uploader
// takes over once the size is known and retains authority over publication.
export class GoFileUploads {
  private readonly pending = new Map<string, Upload>()

  receive(key: string, name: string, data: string, more?: boolean, upload?: string) {
    const now = Date.now()
    for (const [id, entry] of this.pending) if (now - entry.touched >= ttl) this.pending.delete(id)
    const id = upload ?? randomUUID()
    const prior = upload === undefined ? undefined : this.pending.get(id)
    if (upload !== undefined && (!prior || prior.key !== key || prior.name !== name)) throw new Error('upload-not-found')
    if (!prior && more && this.pending.size >= 2) throw new Error('upload-busy')
    const entry: Upload = prior ?? { key, name, parts: [], bytes: 0, touched: now }
    this.pending.delete(id)
    if ((data || more) && !isCanonicalBase64(data)) throw new Error('invalid-chunk')
    const part = Buffer.from(data, 'base64')
    if (part.length > goFileChunkBytes || entry.bytes + part.length > WORKSPACE_UPLOAD_BYTES) throw new Error('upload-too-large')
    entry.parts.push(part)
    entry.bytes += part.length
    entry.touched = now
    if (more) {
      this.pending.set(id, entry)
      return { upload: id } as const
    }
    return { bytes: Buffer.concat(entry.parts, entry.bytes) } as const
  }

  forget(key: string) {
    for (const [id, entry] of this.pending) if (entry.key === key) this.pending.delete(id)
  }

  clear() { this.pending.clear() }
}
