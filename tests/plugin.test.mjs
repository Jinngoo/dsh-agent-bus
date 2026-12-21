import { test } from 'node:test'
import assert from 'node:assert/strict'
import { mkdir, mkdtemp, readdir, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import { apply } from '../src/index.js'
import { resolveBusDir, writeBusMessage } from '../src/bus.js'

const FAST = { pollIntervalMs: 200, heartbeatIntervalMs: 1000, peerTtlMs: 30000, waitMaxMs: 10000 }

function makeAgent(id, { cwd, title = '', status = 'idle', origin } = {}) {
  return {
    id,
    status,
    session: { header: { cwd, ...(origin === undefined ? {} : { origin }) } },
    steered: [],
    steer(message) {
      this.steered.push(message)
    },
  }
}

function makeHarness(t, { workspace, config = {}, agents = [], titles = {}, cleanup = true } = {}) {
  const definitions = new Map()
  const disposers = []
  const state = { workspace, agents: [...agents] }
  const ctx = {
    tools: {
      register(definition) {
        definitions.set(definition.name, definition)
        return () => definitions.delete(definition.name)
      },
    },
    agents: {
      list: () => state.agents,
      get: id => state.agents.find(agent => agent.id === id),
    },
    get(name) {
      if (name !== 'sessionQuery') return undefined
      return {
        readTitle: async (id) => (titles[id] === undefined ? undefined : { title: titles[id] }),
      }
    },
    effect(fn) {
      const dispose = fn()
      if (typeof dispose === 'function') disposers.push(dispose)
      return dispose
    },
  }
  apply(ctx, { ...FAST, ...config })
  const harness = {
    ctx,
    state,
    definitions,
    addAgent(agent) { state.agents.push(agent) },
    removeAgent(id) { state.agents = state.agents.filter(agent => agent.id !== id) },
    async call(toolName, args, agent, signal = new AbortController().signal) {
      const definition = definitions.get(toolName)
      assert.ok(definition, `tool ${toolName} is registered`)
      return await definition.execute(args, { agent, signal, rootCallId: 'test-call' })
    },
    dispose() {
      for (const dispose of disposers.splice(0)) {
        try { dispose() } catch {}
      }
    },
  }
  t.after(async () => {
    harness.dispose()
    await sleep(150)
    if (cleanup) await rm(workspace, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 })
  })
  return harness
}

async function waitFor(predicate, { timeoutMs = 4000, intervalMs = 25 } = {}) {
  const started = Date.now()
  for (;;) {
    if (await predicate()) return
    if (Date.now() - started > timeoutMs) throw new Error('waitFor timed out')
    await new Promise(resolve => setTimeout(resolve, intervalMs))
  }
}

const textOf = message => message.content[0].text
const messageIdOf = text => text.match(/Message id: (m-[A-Za-z0-9-]+)\./)?.[1]
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms))

test('workspace_agents lists same-directory live agents only, self first', async (t) => {
  const ws = await mkdtemp(join(tmpdir(), 'agent-bus-'))
  const a = makeAgent('aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa', { cwd: ws })
  const b = makeAgent('bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb', { cwd: ws, status: 'running' })
  const c = makeAgent('cccccccc-cccc-4ccc-8ccc-cccccccccccc', { cwd: join(ws, 'elsewhere') })
  const sub = makeAgent('dddddddd-dddd-4ddd-8ddd-dddddddddddd', { cwd: ws, origin: 'subagent' })
  const harness = makeHarness(t, {
    workspace: ws,
    agents: [a, b, c, sub],
    titles: { [a.id]: 'alpha', [b.id]: 'beta', [sub.id]: 'helper' },
  })
  const result = await harness.call('workspace_agents', {}, a)
  assert.deepEqual(result.agents.map(row => row.id), [a.id, b.id])
  assert.equal(result.agents[0].is_self, true)
  assert.equal(result.agents[0].title, 'alpha')
  assert.equal(result.agents[1].status, 'running')
  assert.equal(result.agents[1].reach, 'same_process')
  assert.equal(result.agents[1].is_self, false)

  // includeSubagents is exercised on its own workspace so two pollers never share one bus.
  const ws2 = await mkdtemp(join(tmpdir(), 'agent-bus-'))
  const a2 = makeAgent(a.id, { cwd: ws2 })
  const sub2 = makeAgent(sub.id, { cwd: ws2, origin: 'subagent' })
  const withSubagents = makeHarness(t, {
    workspace: ws2, agents: [a2, sub2], titles: { [sub2.id]: 'helper' }, config: { includeSubagents: true },
  })
  const listed = await withSubagents.call('workspace_agents', {}, a2)
  assert.ok(listed.agents.some(row => row.id === sub2.id))
  assert.ok(!listed.agents.some(row => row.id === c.id))
})

test('a message reaches another live agent with durable agent-message attribution', async (t) => {
  const ws = await mkdtemp(join(tmpdir(), 'agent-bus-'))
  const a = makeAgent('aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa', { cwd: ws })
  const b = makeAgent('bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb', { cwd: ws })
  const harness = makeHarness(t, { workspace: ws, agents: [a, b], titles: { [a.id]: 'alpha', [b.id]: 'beta' } })
  const sent = await harness.call('workspace_message', { to: b.id, text: 'Did you just edit src/x.js?' }, a)
  assert.equal(sent.delivered, true)
  assert.equal(sent.timedOut, undefined)

  await waitFor(() => b.steered.length === 1)
  const incoming = b.steered[0]
  assert.equal(incoming.role, 'user')
  assert.deepEqual(incoming.source, { kind: 'agent-message', form: 'relay', senderSessionId: a.id })
  assert.match(textOf(incoming), /Message from another agent on duty in the same workspace: "alpha"/)
  assert.ok(textOf(incoming).includes('Did you just edit src/x.js?'))
  assert.ok(textOf(incoming).includes(`workspace_message({ to: "${a.id}"`))

  // Delivered messages are consumed, the mailbox is empty.
  const mailDir = join(resolveBusDir(ws, '.dsh/agent-bus'), 'mail', b.id)
  await waitFor(async () => (await readdir(mailDir)).length === 0)
})

test('wait_ms resolves when the peer replies, and the reply lands in the caller inbox', async (t) => {
  const ws = await mkdtemp(join(tmpdir(), 'agent-bus-'))
  const a = makeAgent('aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa', { cwd: ws })
  const b = makeAgent('bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb', { cwd: ws })
  const harness = makeHarness(t, { workspace: ws, agents: [a, b], titles: { [a.id]: 'alpha', [b.id]: 'beta' } })

  const pending = harness.call('workspace_message', { to: b.id, text: 'Who changed src/x.js?', wait_ms: 8000 }, a)
  await waitFor(() => b.steered.length === 1)
  const questionId = messageIdOf(textOf(b.steered[0]))
  assert.ok(questionId)

  const reply = await harness.call('workspace_message', { to: a.id, text: 'I did: I renamed the export.', reply_to: questionId }, b)
  assert.equal(reply.delivered, true)

  const result = await pending
  assert.equal(result.delivered, true)
  assert.equal(result.timedOut, false)

  await waitFor(() => a.steered.length === 1)
  const incoming = a.steered[0]
  assert.deepEqual(incoming.source, { kind: 'agent-message', form: 'relay', senderSessionId: b.id })
  assert.match(textOf(incoming), new RegExp(`This answers your message ${questionId}\\.`))
  assert.ok(textOf(incoming).includes('I did: I renamed the export.'))
})

test('a timed-out wait still wakes the caller with a late reply', async (t) => {
  const ws = await mkdtemp(join(tmpdir(), 'agent-bus-'))
  const a = makeAgent('aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa', { cwd: ws })
  const b = makeAgent('bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb', { cwd: ws })
  const harness = makeHarness(t, { workspace: ws, agents: [a, b] })
  const result = await harness.call('workspace_message', { to: b.id, text: 'quick question', wait_ms: 300 }, a)
  assert.equal(result.timedOut, true)
  await waitFor(() => b.steered.length === 1)
  const questionId = messageIdOf(textOf(b.steered[0]))

  await harness.call('workspace_message', { to: a.id, text: 'late answer', reply_to: questionId }, b)
  await waitFor(() => a.steered.length === 1)
  assert.ok(textOf(a.steered[0]).includes('late answer'))
})

test('an agent hosted by another DSH process is discovered from its heartbeat card and can reply through the mailbox', async (t) => {
  const ws = await mkdtemp(join(tmpdir(), 'agent-bus-'))
  const busDir = resolveBusDir(ws, '.dsh/agent-bus')
  const a = makeAgent('aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa', { cwd: ws })
  const external = 'eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee'
  const harness = makeHarness(t, { workspace: ws, agents: [a], titles: { [a.id]: 'alpha' } })

  // Emulate the plugin in another process: one heartbeat card.
  await mkdir(join(busDir, 'peers'), { recursive: true })
  await writeFile(join(busDir, 'peers', `${external}.json`), JSON.stringify({
    v: 1, sessionId: external, title: 'remote worker', status: 'running', origin: null,
    workspaceRoot: ws, cwd: ws, pid: 424242, host: 'other-host', startedAt: Date.now(), updatedAt: Date.now(),
  }), 'utf8')

  const listed = await harness.call('workspace_agents', {}, a)
  const row = listed.agents.find(entry => entry.id === external)
  assert.ok(row, 'external peer is listed')
  assert.equal(row.reach, 'other_process')
  assert.equal(row.title, 'remote worker')

  const sent = await harness.call('workspace_message', { to: external, text: 'are you editing src/y.js?' }, a)
  const outbox = join(busDir, 'mail', external)
  const names = await readdir(outbox)
  assert.equal(names.length, 1)
  const onDisk = JSON.parse(await readFile(join(outbox, names[0]), 'utf8'))
  assert.equal(onDisk.from, a.id)
  assert.equal(onDisk.text, 'are you editing src/y.js?')

  // The other process replies by writing into this session's mailbox.
  await writeBusMessage(busDir, {
    v: 1, id: 'm-ext-reply-1', from: external, fromTitle: 'remote worker', to: a.id,
    text: 'yes, renaming it now', sentAt: Date.now(), replyTo: sent.messageId,
  })
  await waitFor(() => a.steered.length === 1)
  assert.ok(textOf(a.steered[0]).includes('yes, renaming it now'))
  assert.match(textOf(a.steered[0]), new RegExp(`answers your message ${sent.messageId}`))
})

test('a stale heartbeat card is not on duty', async (t) => {
  const ws = await mkdtemp(join(tmpdir(), 'agent-bus-'))
  const busDir = resolveBusDir(ws, '.dsh/agent-bus')
  const a = makeAgent('aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa', { cwd: ws })
  const external = 'ffffffff-ffff-4fff-8fff-ffffffffffff'
  const harness = makeHarness(t, { workspace: ws, agents: [a], config: { peerTtlMs: 5000 } })
  await mkdir(join(busDir, 'peers'), { recursive: true })
  await writeFile(join(busDir, 'peers', `${external}.json`), JSON.stringify({
    v: 1, sessionId: external, title: 'ghost', status: 'running', origin: null,
    workspaceRoot: ws, updatedAt: Date.now() - 60_000,
  }), 'utf8')

  const listed = await harness.call('workspace_agents', {}, a)
  assert.deepEqual(listed.agents.map(row => row.id), [a.id])
  await assert.rejects(
    harness.call('workspace_message', { to: external, text: 'anyone there?' }, a),
    /no on-duty agent with session id/,
  )
})

test('self, unknown targets, and rate limits are refused without touching the bus', async (t) => {
  const ws = await mkdtemp(join(tmpdir(), 'agent-bus-'))
  const a = makeAgent('aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa', { cwd: ws })
  const b = makeAgent('bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb', { cwd: ws })
  const harness = makeHarness(t, { workspace: ws, agents: [a, b], config: { maxMessagesPerMinute: 1 } })

  await assert.rejects(harness.call('workspace_message', { to: a.id, text: 'hi me' }, a), /cannot send a workspace message to yourself/)
  await assert.rejects(harness.call('workspace_message', { to: '99999999-9999-4999-8999-999999999999', text: 'hi' }, a), /no on-duty agent with session id/)
  await assert.rejects(harness.call('workspace_message', { to: b.id, text: '' }, a), /text must not be empty/)
  await assert.rejects(harness.call('workspace_message', { to: b.id, text: 'x', wait_ms: 999999 }, a), /wait_ms must be an integer/)

  await harness.call('workspace_message', { to: b.id, text: 'first' }, a)
  await assert.rejects(harness.call('workspace_message', { to: b.id, text: 'second' }, a), /rate limit/)
  await waitFor(() => b.steered.length === 1)
  assert.ok(textOf(b.steered[0]).includes('first'))
  await sleep(300)
  assert.equal(b.steered.length, 1)
})

test('oversized messages are truncated and delivery failures never throw out of the poller', async (t) => {
  const ws = await mkdtemp(join(tmpdir(), 'agent-bus-'))
  const a = makeAgent('aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa', { cwd: ws })
  const b = makeAgent('bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb', { cwd: ws })
  const harness = makeHarness(t, { workspace: ws, agents: [a, b], config: { maxMessageChars: 200 } })

  await harness.call('workspace_message', { to: b.id, text: 'x'.repeat(500) }, a)
  await waitFor(() => b.steered.length === 1)
  const delivered = textOf(b.steered[0])
  assert.ok(delivered.includes('[truncated by agent-bus at 200 characters]'))
  assert.ok(delivered.length < 800)

  // A target whose steer throws: the poller logs, rolls back, retries, and drops after three tries — it never rejects.
  b.steer = () => { throw new Error('simulated steer failure') }
  await harness.call('workspace_message', { to: b.id, text: 'will fail to deliver' }, a)
  const mailDir = join(resolveBusDir(ws, '.dsh/agent-bus'), 'mail', b.id)
  await waitFor(async () => {
    const names = await readdir(mailDir)
    return names.length === 0
  }, { timeoutMs: 5000 })

  // The poller is still healthy afterwards.
  const c = makeAgent('cccccccc-cccc-4ccc-8ccc-cccccccccccc', { cwd: ws })
  harness.addAgent(c)
  await harness.call('workspace_message', { to: c.id, text: 'still alive' }, a)
  await waitFor(() => c.steered.length === 1)
})

test('dispose removes this process presence and stops the poller', async (t) => {
  const ws = await mkdtemp(join(tmpdir(), 'agent-bus-'))
  const a = makeAgent('aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa', { cwd: ws })
  const harness = makeHarness(t, { workspace: ws, agents: [a] })
  const busDir = resolveBusDir(ws, '.dsh/agent-bus')
  await waitFor(async () => {
    const names = await readdir(join(busDir, 'peers')).catch(() => [])
    return names.includes(`${a.id}.json`)
  })
  harness.dispose()
  const remaining = await readdir(join(busDir, 'peers')).catch(() => [])
  assert.ok(!remaining.includes(`${a.id}.json`))

  // The poller is gone: mail written after dispose is not delivered.
  await writeBusMessage(busDir, {
    v: 1, id: 'm-after-dispose', from: 'bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb', to: a.id,
    text: 'should not arrive', sentAt: Date.now(),
  })
  await sleep(500)
  assert.equal(a.steered.length, 0)
})
