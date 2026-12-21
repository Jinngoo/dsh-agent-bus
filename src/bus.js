/**
 * File-bus primitives for @jinngoo/dsh-agent-bus.
 *
 * Everything the plugin keeps outside a Session log lives under one workspace
 * directory (default `.dsh/agent-bus/`):
 *
 *   peers/<sessionId>.json              presence card, refreshed by heartbeat
 *   mail/<recipientSessionId>/<ts>-<rand>.json   pending message
 *
 * A card or message is a small self-contained JSON file written to a temp name
 * and renamed into place, so readers never observe a half-written document.
 * Only one consumer drains a mailbox; a `.claimed-*` rename is the claim token.
 * Nothing here throws on corrupt input: malformed files are reported as
 * absent and garbage-collected by the caller.
 *
 * @module @jinngoo/dsh-agent-bus/bus
 */

import { randomBytes } from 'node:crypto'
import { mkdir, readdir, readFile, rename, stat, unlink, writeFile } from 'node:fs/promises'
import { dirname, join, resolve, sep } from 'node:path'

/** Bump when a persisted record shape changes incompatibly. */
export const BUS_VERSION = 1

/** Session ids are UUIDs today; refuse anything that could escape a path segment. */
const SAFE_ID = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/

/** Bounded read: cards and messages are small; anything larger is not ours. */
export const MAX_RECORD_BYTES = 128 * 1024

/** @param {unknown} id */
export function isSafeId(id) {
  return typeof id === 'string' && SAFE_ID.test(id)
}

/**
 * Return a resolved absolute workspace root, or undefined when the header has none.
 * @param {unknown} root
 */
export function normalizeRoot(root) {
  if (typeof root !== 'string' || root.trim() === '') return undefined
  try {
    return resolve(root)
  } catch {
    return undefined
  }
}

/**
 * Compare two already-resolved paths the way the platform compares them.
 * @param {string | undefined} left
 * @param {string | undefined} right
 */
export function samePath(left, right) {
  if (typeof left !== 'string' || typeof right !== 'string') return false
  if (process.platform === 'win32') return left.toLowerCase() === right.toLowerCase()
  return left === right
}

/**
 * Resolve the bus directory under a workspace root. A configured directory that
 * would escape the workspace is rejected instead of silently writing elsewhere.
 * @param {string} workspaceRoot
 * @param {string | undefined} relative
 * @returns {string | undefined}
 */
export function resolveBusDir(workspaceRoot, relative) {
  if (typeof workspaceRoot !== 'string' || workspaceRoot.trim() === '') return undefined
  const root = resolve(workspaceRoot)
  const rel = typeof relative === 'string' && relative.trim() !== '' ? relative : '.dsh/agent-bus'
  let dir
  try {
    dir = resolve(root, rel)
  } catch {
    return undefined
  }
  if (dir === root) return undefined
  const prefix = root.endsWith(sep) ? root : root + sep
  return dir.startsWith(prefix) ? dir : undefined
}

/** @param {string} busDir */
export const peersDir = busDir => join(busDir, 'peers')

/** @param {string} busDir @param {string} recipientId */
export const mailDir = (busDir, recipientId) => join(busDir, 'mail', recipientId)

/** @param {string} busDir @param {string} id */
export const peerFile = (busDir, id) => join(busDir, 'peers', `${id}.json`)

/** @param {unknown} value */
export function isPeerCard(value) {
  return value !== null && typeof value === 'object'
    && value.v === BUS_VERSION
    && isSafeId(value.sessionId)
    && typeof value.updatedAt === 'number' && Number.isFinite(value.updatedAt)
    && typeof value.workspaceRoot === 'string' && value.workspaceRoot.length > 0
}

/** @param {unknown} value */
export function isBusMessage(value) {
  return value !== null && typeof value === 'object'
    && value.v === BUS_VERSION
    && isSafeId(value.id) && isSafeId(value.from) && isSafeId(value.to)
    && value.from !== value.to
    && typeof value.text === 'string' && value.text.length > 0
    && typeof value.sentAt === 'number' && Number.isFinite(value.sentAt)
    && (value.replyTo === undefined || isSafeId(value.replyTo))
    && (value.fromTitle === undefined || typeof value.fromTitle === 'string')
}

/**
 * Write one JSON document atomically: a private temp name in the same directory,
 * then rename over the destination. Cleanup of the temp file is best-effort.
 * @param {string} filePath
 * @param {unknown} value
 */
export async function writeJsonAtomic(filePath, value) {
  await mkdir(dirname(filePath), { recursive: true })
  const temp = `${filePath}.tmp-${process.pid}-${randomBytes(6).toString('hex')}`
  try {
    await writeFile(temp, JSON.stringify(value), 'utf8')
    await rename(temp, filePath)
  } catch (error) {
    await unlink(temp).catch(() => {})
    throw error
  }
}

/**
 * Parse a small JSON document; any failure (missing, oversized, corrupt) is
 * reported as undefined so one bad peer never breaks a scan.
 * @param {string} filePath
 * @param {number} [maxBytes]
 * @returns {Promise<unknown>}
 */
export async function readJsonBounded(filePath, maxBytes = MAX_RECORD_BYTES) {
  try {
    const info = await stat(filePath)
    if (!info.isFile() || info.size > maxBytes) return undefined
    return JSON.parse(await readFile(filePath, 'utf8'))
  } catch {
    return undefined
  }
}

/**
 * Read every well-formed presence card in one bus directory.
 * @param {string} busDir
 */
export async function listPeerCards(busDir) {
  const dir = peersDir(busDir)
  let names
  try {
    names = await readdir(dir)
  } catch (error) {
    if (error?.code === 'ENOENT') return []
    throw error
  }
  const cards = []
  for (const name of names) {
    if (!name.endsWith('.json')) continue
    const card = await readJsonBounded(join(dir, name))
    if (isPeerCard(card) && name === `${card.sessionId}.json`) cards.push(card)
  }
  return cards
}

/**
 * @param {string} busDir
 * @param {object} card
 * @returns {Promise<string>} the card path
 */
export async function writePeerCard(busDir, card) {
  const file = peerFile(busDir, card.sessionId)
  await writeJsonAtomic(file, card)
  return file
}

/**
 * Pending message file names for one recipient, oldest first (the timestamp
 * prefix makes lexical order chronological).
 * @param {string} busDir
 * @param {string} recipientId
 */
export async function listPendingMail(busDir, recipientId) {
  const dir = mailDir(busDir, recipientId)
  let names
  try {
    names = await readdir(dir)
  } catch (error) {
    if (error?.code === 'ENOENT') return []
    throw error
  }
  return names.filter(name => name.endsWith('.json')).sort()
}

/**
 * @param {string} busDir
 * @param {object} message
 * @returns {Promise<string>} the written file path
 */
export async function writeBusMessage(busDir, message) {
  const dir = mailDir(busDir, message.to)
  const name = `${String(message.sentAt).padStart(14, '0')}-${randomBytes(4).toString('hex')}.json`
  const file = join(dir, name)
  await writeJsonAtomic(file, message)
  return file
}

/** @param {number} [now] */
export function newMessageId(now = Date.now()) {
  return `m-${now.toString(36)}-${randomBytes(4).toString('hex')}`
}

/** Remove one file, ignoring every failure. @param {string} file */
export async function removeFileQuietly(file) {
  try {
    await unlink(file)
    return true
  } catch {
    return false
  }
}

/**
 * Unlink a temp/claim file once it is older than `maxAgeMs`.
 * @param {string} file
 * @param {number} maxAgeMs
 * @param {number} now
 */
export async function pruneIfOld(file, maxAgeMs, now) {
  try {
    const info = await stat(file)
    if (now - info.mtimeMs > maxAgeMs) await unlink(file)
  } catch {
    // already gone or unreadable — nothing to prune
  }
}
