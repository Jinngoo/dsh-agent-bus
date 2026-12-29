/**
 * Integration tests for the cross-machine path. Two agent-bus instances are
 * wired through an in-memory stand-in for DS Harness Remote's third-party
 * plugin stream: `registerPluginStream` on the host side and
 * `openPluginStream` on the client side, with real plugin code on both ends.
 */
import { test } from 'node:test'
import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import { apply } from '../src/index.js'

const FAST = { pollIntervalMs: 200, heartbeatIntervalMs: 1000, peerTtlMs: 30000, waitMaxMs: 10000, remoteTimeoutMs: 500, remoteCacheMs: 50 }
const WIN = 'session-11111111-1111-4111-8111-111111111111'
const MAC = 'session-22222222-2222-4222-8222-222222222222'
const WIN_DEVICE = 'win-device-0001'
const MAC_DEVICE = 'mac-device-0001'

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms))
const textOf = message => message.content[0].text
const messageIdOf = text => text.match(/Message id: (m-[A-Za-z0-9-]+)\./)?.[1]

async function waitFor(predicate, { timeoutMs = 4000, intervalMs = 20 } = {}) {
  const started = Date.now()
  for (;;) {
    if (await predicate()) return
    if (Date.now() - started > timeoutMs) throw new Error('waitFor timed out')
    await sleep(intervalMs)
  }
}

/** In-memory duplex pair with the semantics the Remote plugin stream exposes. */
function createStreamPair() {
  function side() {
    const queue = []
    let pending = null
    let closed = false
    const controller = new AbortController()
    const self = {
      signal: controller.signal,
      _other: null,
      _push(buf) {
        if (closed) return
        if (pending !== null) {
          const resolve = pending
          pending = null
          resolve(buf)
        } else {
          queue.push(buf)
        }
      },
      read() {
        if (queue.length > 0) return Promise.resolve(queue.shift())
        if (closed) return Promise.resolve(null)
        return new Promise(resolve => { pending = resolve })
      },
      async write(bytes) {
        if (closed) throw new Error('stream closed')
        const copy = Buffer.from(bytes)
        const other = self._other
        queueMicrotask(() => other._push(copy))
      },
      _shutdown() {
        if (closed) return
        closed = true
        controller.abort()
        if (pending !== null) {
          const resolve = pending
          pending = null
          resolve(null)
        }
      },
      close() {
        self._shutdown()
        self._other?._shutdown()
      },
    }
    return self
  }
  const client = side()
  const host = side()
  client._other = host
  host._other = client
  return { client, host }
}

/** Tiny in-memory version of ds-harness-remote's plugin-stream surface. */
function createRemoteNet() {
  const endpoints = new Map()
  const hostObjects = new Map()
  return {
    hasHandler: (deviceId, endpoint) => endpoints.get(deviceId)?.has(endpoint) === true,
    hostFor(deviceId) {
      if (!hostObjects.has(deviceId)) {
        hostObjects.set(deviceId, {
          registerPluginStream(_ctx, endpoint, handler) {
            if (typeof handler !== 'function' || endpoint !== 'agent-bus/bus') throw new Error('Invalid plugin stream registration')
            if (!endpoints.has(deviceId)) endpoints.set(deviceId, new Map())
            if (endpoints.get(deviceId).has(endpoint)) throw new Error('Invalid plugin stream registration')
            endpoints.get(deviceId).set(endpoint, handler)
            return () => { endpoints.get(deviceId)?.delete(endpoint) }
          },
        })
      }
      return hostObjects.get(deviceId)
    },
    clientFor(callerDeviceId) {
      return {
        async openPluginStream(_ctx, targetDeviceId, packageName, endpoint, signal) {
          if (packageName !== '@jinngoo/dsh-agent-bus' || endpoint !== 'agent-bus/bus') {
            throw new Error('Plugin stream unavailable')
          }
          const handler = endpoints.get(targetDeviceId)?.get(endpoint)
          if (handler === undefined) throw new Error('Plugin stream unavailable')
          if (signal?.aborted) throw new Error('operation aborted')
          const pair = createStreamPair()
          Promise.resolve().then(() => handler(pair.host, callerDeviceId)).catch(() => {})
          return pair.client
        },
      }
    },
  }
}

function makeAgent(id, { cwd, title = '', status = 'idle' } = {}) {
  return {
    id,
    status,
    session: { header: { cwd } },
    steered: [],
    steer(message) {
      this.steered.push(message)
    },
  }
}

function makeHarness(t, { workspace, config = {}, agents = [], titles = {}, deviceId, net }) {
  const definitions = new Map()
  const disposers = []
  const state = { agents: [...agents] }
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
      if (name === 'sessionQuery') {
        return { readTitle: async id => (titles[id] === undefined ? undefined : { title: titles[id] }) }
      }
      if (name === 'dsHarnessRemote') return net.hostFor(deviceId)
      if (name === 'dsHarnessRemoteClient') return net.clientFor(deviceId)
      return undefined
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
    await sleep(120)
    await rm(workspace, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 })
  })
  return harness
}

async function makeMachine(t, { deviceId, net, agentId, title, config, cwdTag }) {
  const workspace = await mkdtemp(join(tmpdir(), `agent-bus-${cwdTag}-`))
  const agent = makeAgent(agentId, { cwd: workspace, title })
  const harness = makeHarness(t, {
    workspace, agents: [agent], titles: { [agentId]: title }, deviceId, net, config,
  })
  return { workspace, agent, harness }
}

test('two machines in one room discover each other and complete a question / wait / reply round trip in both directions', async (t) => {
  const net = createRemoteNet()
  const win = await makeMachine(t, {
    deviceId: WIN_DEVICE, net, agentId: WIN, title: 'win-agent', cwdTag: 'win1',
    config: { room: 'proj-x', remotePeers: [{ name: 'Mac', deviceId: MAC_DEVICE }] },
  })
  const mac = await makeMachine(t, {
    deviceId: MAC_DEVICE, net, agentId: MAC, title: 'mac-agent', cwdTag: 'mac1',
    config: { room: 'proj-x', remotePeers: [{ name: 'Win', deviceId: WIN_DEVICE }] },
  })
  await waitFor(() => net.hasHandler(MAC_DEVICE, 'agent-bus/bus') && net.hasHandler(WIN_DEVICE, 'agent-bus/bus'))

  // Windows sees its own local agent and the Mac agent, marked as remote with a host label.
  const listed = await win.harness.call('workspace_agents', {}, win.agent)
  assert.deepEqual(listed.unavailable, [])
  const own = listed.agents.find(row => row.id === WIN)
  const remote = listed.agents.find(row => row.id === MAC)
  assert.equal(own.is_self, true)
  assert.equal(own.reach, 'same_process')
  assert.equal(remote.reach, 'remote')
  assert.equal(remote.host, 'Mac')
  assert.equal(remote.title, 'mac-agent')
  assert.equal(remote.status, 'idle')

  // Windows asks the Mac agent and waits; the Mac agent receives a peer message.
  const pending = win.harness.call('workspace_message', { to: MAC, text: 'remote ping from windows', wait_ms: 5000 }, win.agent)
  await waitFor(() => mac.agent.steered.length === 1)
  const question = textOf(mac.agent.steered[0])
  assert.match(question, /Message from another agent on duty in the same workspace: "win-agent"/)
  const questionId = messageIdOf(question)
  assert.ok(questionId)
  const inbound = mac.agent.steered[0]
  assert.deepEqual(inbound.source, { kind: 'agent-message', form: 'relay', senderSessionId: WIN })

  // The Mac agent answers; the Windows waiter resolves and the reply enters the Windows inbox.
  const reply = await mac.harness.call('workspace_message', { to: WIN, text: 'remote pong from mac', reply_to: questionId }, mac.agent)
  assert.equal(reply.delivered, true)
  const result = await pending
  assert.equal(result.delivered, true)
  assert.equal(result.timedOut, false)
  await waitFor(() => win.agent.steered.length === 1)
  const incoming = textOf(win.agent.steered[0])
  assert.ok(incoming.includes('remote pong from mac'))
  assert.match(incoming, new RegExp(`This answers your message ${questionId}\\.`))

  // The other direction works too: Mac asks Windows and waits for its reply.
  const reversePending = mac.harness.call('workspace_message', { to: WIN, text: 'second question from mac', wait_ms: 5000 }, mac.agent)
  await waitFor(() => win.agent.steered.length === 2)
  const secondQuestionId = messageIdOf(textOf(win.agent.steered[1]))
  assert.ok(secondQuestionId)
  const answer = await win.harness.call('workspace_message', { to: MAC, text: 'second answer from windows', reply_to: secondQuestionId }, win.agent)
  assert.equal(answer.delivered, true)
  const reverseResult = await reversePending
  assert.equal(reverseResult.timedOut, false)
  await waitFor(() => mac.agent.steered.length === 2)
  assert.ok(textOf(mac.agent.steered[1]).includes('second answer from windows'))
})

test('an unreachable remote peer is reported without hiding local peers', async (t) => {
  const net = createRemoteNet()
  const win = await makeMachine(t, {
    deviceId: WIN_DEVICE, net, agentId: WIN, title: 'win-agent', cwdTag: 'win2',
    config: { room: 'proj-x', remotePeers: [{ name: 'Mac', deviceId: MAC_DEVICE }] },
  })
  // The remote handler exists, but the Mac has not registered / allowed our stream yet.
  const listed = await win.harness.call('workspace_agents', {}, win.agent)
  assert.deepEqual(listed.agents.map(row => row.id), [WIN])
  assert.equal(listed.unavailable.length, 1)
  assert.equal(listed.unavailable[0].name, 'Mac')
  assert.match(listed.unavailable[0].reason, /Plugin stream unavailable/)
  await assert.rejects(
    win.harness.call('workspace_message', { to: MAC, text: 'anyone there?', wait_ms: 5000 }, win.agent),
    /no on-duty agent with session id .* Remote peers unavailable: Mac \(Plugin stream unavailable\)/,
  )
})

test('the remote host refuses a different room and accepts a same-room caller even when the caller is not in its outbound remotePeers list', async (t) => {
  const net = createRemoteNet()
  const win = await makeMachine(t, {
    deviceId: WIN_DEVICE, net, agentId: WIN, title: 'win-agent', cwdTag: 'win3',
    config: { room: 'proj-x', remotePeers: [{ name: 'Mac', deviceId: MAC_DEVICE }] },
  })
  // Same peer, different room on the Mac.
  const macB = await makeMachine(t, {
    deviceId: MAC_DEVICE, net, agentId: MAC, title: 'mac-agent', cwdTag: 'mac3b',
    config: { room: 'other-room', remotePeers: [{ name: 'Win', deviceId: WIN_DEVICE }] },
  })
  await waitFor(() => net.hasHandler(MAC_DEVICE, 'agent-bus/bus'))
  const mismatch = await win.harness.call('workspace_agents', {}, win.agent)
  assert.deepEqual(mismatch.agents.map(row => row.id), [WIN])
  assert.match(mismatch.unavailable[0].reason, /ROOM_MISMATCH/)
  assert.equal(macB.harness.definitions.has('workspace_agents'), true)

  // The host and client identities of one install differ, so inbound callers are
  // not required to appear in the receiver's outbound remotePeers list. The room
  // is the application-level filter on top of Remote's authenticated transport.
  const net2 = createRemoteNet()
  const win2 = await makeMachine(t, {
    deviceId: WIN_DEVICE, net: net2, agentId: WIN, title: 'win-agent', cwdTag: 'win3c',
    config: { room: 'proj-x', remotePeers: [{ name: 'Mac', deviceId: MAC_DEVICE }] },
  })
  await makeMachine(t, {
    deviceId: MAC_DEVICE, net: net2, agentId: MAC, title: 'mac-agent', cwdTag: 'mac3c',
    config: { room: 'proj-x', remotePeers: [{ name: 'Other', deviceId: 'other-device-0003' }] },
  })
  await waitFor(() => net2.hasHandler(MAC_DEVICE, 'agent-bus/bus'))
  const accepted = await win2.harness.call('workspace_agents', {}, win2.agent)
  assert.deepEqual(accepted.agents.map(row => row.id), [WIN, MAC])
  assert.equal(accepted.agents[1].reach, 'remote')
  assert.equal(accepted.agents[1].host, 'Mac')
  assert.deepEqual(accepted.unavailable, [])
})

test('without room + peers configured the remote transport stays inert', async (t) => {
  const net = createRemoteNet()
  const win = await makeMachine(t, {
    deviceId: WIN_DEVICE, net, agentId: WIN, title: 'win-agent', cwdTag: 'win4',
    config: {}, // no room / peers
  })
  assert.equal(net.hasHandler(WIN_DEVICE, 'agent-bus/bus'), false)
  const listed = await win.harness.call('workspace_agents', {}, win.agent)
  assert.deepEqual(listed.agents.map(row => row.id), [WIN])
  assert.deepEqual(listed.unavailable, [])
})
