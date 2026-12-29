import { test } from 'node:test'
import assert from 'node:assert/strict'

import {
  REMOTE_ENDPOINT, REMOTE_PACKAGE, REMOTE_PROTOCOL, createStreamHandler, encodeFrame,
  openExchange, readFrame, sanitizePresenceRow, withTimeout,
} from '../src/remote.js'

/** Minimal readable/writable stream backed by a queue of chunks. */
function chunkStream(chunks, { hang = false } = {}) {
  const queue = [...chunks]
  const written = []
  let closed = false
  return {
    written,
    closed: () => closed,
    async read() {
      if (queue.length > 0) return queue.shift()
      if (hang) return await new Promise(() => {})
      return null
    },
    async write(bytes) {
      written.push(Buffer.from(bytes))
    },
    close() {
      closed = true
    },
  }
}

test('encodeFrame / readFrame: one newline-delimited JSON frame across arbitrary chunks', async () => {
  const frame = { v: 1, t: 'send', room: 'proj-x', message: { text: '你好\n世界' } }
  const bytes = encodeFrame(frame)
  assert.equal(bytes[bytes.length - 1], 0x0a)

  for (const split of [1, 3, 7, bytes.length]) {
    const chunks = []
    for (let i = 0; i < bytes.length; i += split) chunks.push(bytes.subarray(i, i + split))
    const parsed = await readFrame(chunkStream(chunks), { timeoutMs: 500 })
    assert.deepEqual(parsed, frame)
  }
})

test('readFrame rejects truncated, oversized, malformed and silent streams', async () => {
  await assert.rejects(readFrame(chunkStream([Buffer.from('{"a":1}')]), { timeoutMs: 300 }), /closed before a complete frame/)
  await assert.rejects(readFrame(chunkStream([Buffer.from('not json\n')]), { timeoutMs: 300 }), /not valid JSON/)
  await assert.rejects(readFrame(chunkStream([Buffer.from('[1,2]\n')]), { timeoutMs: 300 }), /not an object/)
  await assert.rejects(readFrame(chunkStream([Buffer.from('{"pad":"'), Buffer.alloc(2048, 0x61), Buffer.from('\n')]), { timeoutMs: 300, maxBytes: 1024 }), /too large/)
  await assert.rejects(readFrame(chunkStream([], { hang: true }), { timeoutMs: 120 }), /timed out/)
})

test('withTimeout keeps the winning value and clears its timer', async () => {
  assert.equal(await withTimeout(Promise.resolve(42), 100, 'nope'), 42)
  await assert.rejects(withTimeout(new Promise(() => {}), 60, 'custom timeout'), /custom timeout/)
})

test('createStreamHandler answers one request, closes the stream, and reports failures as error frames', async () => {
  const requests = []
  const stream = chunkStream([encodeFrame({ v: 1, t: 'ping', room: 'r' })])
  const handler = createStreamHandler(async (frame, peer) => {
    requests.push({ frame, peer })
    return { v: REMOTE_PROTOCOL, t: 'pong', ok: true }
  }, { timeoutMs: 500 })
  await handler(stream, 'peer-1')
  assert.deepEqual(requests[0], { frame: { v: 1, t: 'ping', room: 'r' }, peer: 'peer-1' })
  assert.deepEqual(JSON.parse(Buffer.concat(stream.written).toString('utf8').trim()), { v: 1, t: 'pong', ok: true })
  assert.equal(stream.closed(), true)

  const failingStream = chunkStream([encodeFrame({ v: 1, t: 'boom' })])
  const failingHandler = createStreamHandler(async () => { throw new Error('explode') }, { timeoutMs: 500 })
  await failingHandler(failingStream, 'peer-1')
  assert.deepEqual(JSON.parse(Buffer.concat(failingStream.written).toString('utf8').trim()), { v: 1, t: 'error', ok: false, error: 'INTERNAL_ERROR' })
  assert.equal(failingStream.closed(), true)

  // No request arrives: handler settles without writing and still closes the stream.
  const empty = chunkStream([], { hang: true })
  await createStreamHandler(async () => ({ ok: true }), { timeoutMs: 80 })(empty, 'peer-1')
  assert.equal(empty.written.length, 0)
  assert.equal(empty.closed(), true)
})

test('openExchange sends one request frame on the expected endpoint and returns the response', async () => {
  const calls = []
  const stream = chunkStream([encodeFrame({ v: 1, t: 'ack', ok: true, messageId: 'm-1' })])
  const client = {
    async openPluginStream(ctx, deviceId, packageName, endpoint, signal) {
      calls.push({ ctx, deviceId, packageName, endpoint, aborted: signal.aborted })
      return stream
    },
  }
  const ctx = { fake: true }
  const response = await openExchange(client, ctx, 'device-mac', { t: 'send', room: 'r', message: { id: 'm-1' } }, { timeoutMs: 500 })
  assert.deepEqual(response, { v: 1, t: 'ack', ok: true, messageId: 'm-1' })
  assert.equal(calls.length, 1)
  assert.equal(calls[0].ctx, ctx)
  assert.equal(calls[0].deviceId, 'device-mac')
  assert.equal(calls[0].packageName, REMOTE_PACKAGE)
  assert.equal(calls[0].endpoint, REMOTE_ENDPOINT)
  const sent = JSON.parse(Buffer.concat(stream.written).toString('utf8').trim())
  assert.deepEqual(sent, { v: 1, t: 'send', room: 'r', message: { id: 'm-1' } })
  assert.equal(stream.closed(), true)
})

test('openExchange surfaces an unavailable stream and a protocol mismatch', async () => {
  await assert.rejects(
    openExchange({ openPluginStream: async () => { throw new Error('Plugin stream unavailable') } }, {}, 'd', { t: 'discover' }, { timeoutMs: 200 }),
    /Plugin stream unavailable/,
  )
  const wrong = chunkStream([encodeFrame({ v: 99, t: 'presence', ok: true })])
  await assert.rejects(
    openExchange({ openPluginStream: async () => wrong }, {}, 'd', { t: 'discover' }, { timeoutMs: 200 }),
    /unsupported agent-bus protocol version/,
  )
  assert.equal(wrong.closed(), true)
})

test('sanitizePresenceRow keeps only well-formed presence rows', () => {
  assert.deepEqual(sanitizePresenceRow({ id: 'session-1', title: 'abc', status: 'running', extra: 1 }), { id: 'session-1', title: 'abc', status: 'running' })
  assert.deepEqual(sanitizePresenceRow({ id: 'x', title: 5, status: 'weird' }), { id: 'x', title: '', status: 'idle' })
  assert.equal(sanitizePresenceRow({ id: '../escape' }), undefined)
  assert.equal(sanitizePresenceRow(null), undefined)
})
