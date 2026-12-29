/**
 * Cross-machine transport for @jinngoo/dsh-agent-bus over DS Harness Remote's
 * third-party plugin stream ("双向二进制流").
 *
 * The Remote plugin (ds-harness-remote) has already done device pairing,
 * account trust, E2E encryption, P2P/relay and reconnection. A third-party
 * plugin only registers a byte-stream endpoint on the host side and opens
 * streams to trusted peer devices from the client side:
 *
 *   host.registerPluginStream(ctx, 'agent-bus/bus', handler)
 *   client.openPluginStream(ctx, deviceId, '@jinngoo/dsh-agent-bus', 'agent-bus/bus', signal)
 *
 * The host owner allows the stream once under Remote's "third-party plugin
 * access" settings. This module defines the tiny wire protocol on top:
 *
 *   one stream = one request frame + one response frame, newline-delimited JSON
 *
 *   -> {"v":1,"t":"discover","room":"..."}
 *   <- {"v":1,"t":"presence","ok":true,"agents":[...],"host":"..."}
 *   -> {"v":1,"t":"send","room":"...","message":{...}}
 *   <- {"v":1,"t":"ack","ok":true,"messageId":"..."}   |  {"v":1,"t":"error","ok":false,"error":"CODE"}
 *
 * Keeping one exchange per stream matches the Remote plugin's own guidance
 * ("禁止自动重发未确认数据", one read + one write per direction) and makes
 * stream lifecycle trivial to reason about. Callers never retry a send
 * automatically after an unknown outcome.
 *
 * @module @jinngoo/dsh-agent-bus/remote
 */

export const REMOTE_PACKAGE = '@jinngoo/dsh-agent-bus'
export const REMOTE_ENDPOINT = 'agent-bus/bus'
export const REMOTE_PROTOCOL = 1
export const REMOTE_MAX_FRAME_BYTES = 128 * 1024
export const DEFAULT_REMOTE_TIMEOUT_MS = 6000

/**
 * Encode one newline-delimited JSON frame.
 * @param {unknown} value
 * @returns {Uint8Array}
 */
export function encodeFrame(value) {
  return Buffer.from(`${JSON.stringify(value)}\n`, 'utf8')
}

/**
 * Race a promise against a timer without leaking the timer.
 * @template T
 * @param {Promise<T>} promise
 * @param {number} ms
 * @param {string} [message]
 * @returns {Promise<T>}
 */
export async function withTimeout(promise, ms, message = 'timed out') {
  let timer
  try {
    return await Promise.race([
      promise,
      new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error(message)), ms)
        timer.unref?.()
      }),
    ])
  } finally {
    clearTimeout(timer)
  }
}

/**
 * Read one newline-terminated JSON object from a plugin stream. A single
 * exchange owns the stream, so bytes after the first newline are not expected.
 * @param {{ read: () => Promise<Uint8Array | null> }} stream
 * @param {{ timeoutMs?: number, maxBytes?: number }} [options]
 * @returns {Promise<Record<string, unknown>>}
 */
export async function readFrame(stream, { timeoutMs = DEFAULT_REMOTE_TIMEOUT_MS, maxBytes = REMOTE_MAX_FRAME_BYTES } = {}) {
  const chunks = []
  let size = 0
  for (;;) {
    const chunk = await withTimeout(
      Promise.resolve().then(() => stream.read()),
      timeoutMs,
      'remote stream read timed out',
    )
    if (chunk === null || chunk === undefined) throw new Error('remote stream closed before a complete frame')
    const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)
    chunks.push(buf)
    size += buf.length
    if (size > maxBytes) throw new Error('remote frame is too large')
    const merged = chunks.length === 1 ? chunks[0] : Buffer.concat(chunks, size)
    const newline = merged.indexOf(0x0a)
    if (newline >= 0) {
      let value
      try {
        value = JSON.parse(merged.subarray(0, newline).toString('utf8'))
      } catch {
        throw new Error('remote frame is not valid JSON')
      }
      if (value === null || typeof value !== 'object' || Array.isArray(value)) {
        throw new Error('remote frame is not an object')
      }
      return value
    }
  }
}

/**
 * Build the plugin-stream handler registered on the Host side. It reads one
 * request, hands it to `handleRequest`, writes the returned response and
 * always closes the stream. Failures are reported to `log`; they never reject
 * out of the handler.
 * @param {(frame: Record<string, unknown>, peerDeviceId: string) => Promise<Record<string, unknown> | undefined>} handleRequest
 * @param {{ timeoutMs?: number, maxBytes?: number, log?: (message: string) => void }} [options]
 * @returns {(stream: { read: Function, write: Function, close: Function }, peerDeviceId: string) => Promise<void>}
 */
export function createStreamHandler(handleRequest, { timeoutMs = DEFAULT_REMOTE_TIMEOUT_MS, maxBytes = REMOTE_MAX_FRAME_BYTES, log } = {}) {
  return async function handleStream(stream, peerDeviceId) {
    try {
      const frame = await readFrame(stream, { timeoutMs, maxBytes })
      let response
      try {
        response = await handleRequest(frame, peerDeviceId)
      } catch (error) {
        response = { v: REMOTE_PROTOCOL, t: 'error', ok: false, error: 'INTERNAL_ERROR' }
        try { log?.(`remote request handler failed: ${error instanceof Error ? error.message : String(error)}`) } catch {}
      }
      if (response !== undefined && response !== null) {
        await withTimeout(
          Promise.resolve().then(() => stream.write(encodeFrame(response))),
          timeoutMs,
          'remote stream write timed out',
        )
      }
    } catch (error) {
      try { log?.(`remote stream failed: ${error instanceof Error ? error.message : String(error)}`) } catch {}
    } finally {
      try { stream.close() } catch {}
    }
  }
}

/**
 * Client-side helper: open one short-lived plugin stream to `deviceId`, send
 * one request frame and read one response frame. The stream is always closed.
 * @param {{ openPluginStream: Function }} client the ctx.dsHarnessRemoteClient service
 * @param {unknown} ctx plugin context passed through to openPluginStream
 * @param {string} deviceId target host device id (remote_list_hosts hostId)
 * @param {Record<string, unknown>} request request fields without `v`
 * @param {{ signal?: AbortSignal, timeoutMs?: number, maxBytes?: number }} [options]
 * @returns {Promise<Record<string, unknown>>}
 */
export async function openExchange(client, ctx, deviceId, request, { signal, timeoutMs = DEFAULT_REMOTE_TIMEOUT_MS, maxBytes = REMOTE_MAX_FRAME_BYTES } = {}) {
  if (typeof client?.openPluginStream !== 'function') throw new Error('remote client runtime is unavailable')
  if (signal?.aborted) throw new Error('remote request was cancelled')
  const controller = new AbortController()
  const timer = setTimeout(() => controller.abort(new Error('remote request timed out')), timeoutMs)
  timer.unref?.()
  const signals = [controller.signal]
  if (signal !== undefined) signals.push(signal)
  let stream
  try {
    stream = await withTimeout(
      Promise.resolve().then(() => client.openPluginStream(ctx, deviceId, REMOTE_PACKAGE, REMOTE_ENDPOINT, AbortSignal.any(signals))),
      timeoutMs,
      'opening the remote plugin stream timed out',
    )
    const frame = { v: REMOTE_PROTOCOL, ...request }
    await withTimeout(
      Promise.resolve().then(() => stream.write(encodeFrame(frame))),
      timeoutMs,
      'remote write timed out',
    )
    const response = await readFrame(stream, { timeoutMs, maxBytes })
    if (response.v !== REMOTE_PROTOCOL) throw new Error('remote peer speaks an unsupported agent-bus protocol version')
    return response
  } finally {
    clearTimeout(timer)
    if (stream !== undefined) {
      try { stream.close() } catch {}
    }
  }
}

/**
 * Validate one presence row returned by a remote host.
 * @param {unknown} row
 * @returns {{ id: string, title: string, status: 'running' | 'idle' } | undefined}
 */
export function sanitizePresenceRow(row) {
  if (row === null || typeof row !== 'object') return undefined
  const value = /** @type {Record<string, unknown>} */ (row)
  if (typeof value.id !== 'string' || !/^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/.test(value.id)) return undefined
  return {
    id: value.id,
    title: typeof value.title === 'string' ? value.title.slice(0, 200) : '',
    status: value.status === 'running' ? 'running' : 'idle',
  }
}
