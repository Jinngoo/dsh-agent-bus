import { test } from 'node:test'
import assert from 'node:assert/strict'
import { mkdtemp, mkdir, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import {
  BUS_VERSION, isBusMessage, isPeerCard, isSafeId, listPeerCards, listPendingMail,
  newMessageId, normalizeRoot, resolveBusDir, samePath, writeBusMessage, writeJsonAtomic,
  writePeerCard,
} from '../src/bus.js'

test('safe ids reject anything that could escape a path segment', () => {
  assert.equal(isSafeId('3f0f0a1e-6a8e-4b5f-9a3f-1a2b3c4d5e6f'), true)
  assert.equal(isSafeId('m-abc123-deadbeef'), true)
  assert.equal(isSafeId(''), false)
  assert.equal(isSafeId('../evil'), false)
  assert.equal(isSafeId('a/b'), false)
  assert.equal(isSafeId('a\\b'), false)
  assert.equal(isSafeId(null), false)
})

test('resolveBusDir stays inside the workspace root', async () => {
  const ws = await mkdtemp(join(tmpdir(), 'agent-bus-'))
  try {
    const dir = resolveBusDir(ws, '.dsh/agent-bus')
    assert.equal(dir.toLowerCase(), join(ws, '.dsh', 'agent-bus').toLowerCase())
    assert.equal(resolveBusDir(ws, '../outside'), undefined)
    assert.equal(resolveBusDir(ws, '..'), undefined)
    assert.equal(resolveBusDir(ws, '.'), undefined)
    assert.equal(resolveBusDir(ws, undefined)?.toLowerCase(), join(ws, '.dsh', 'agent-bus').toLowerCase())
    assert.equal(resolveBusDir('', '.dsh/agent-bus'), undefined)
  } finally {
    await rm(ws, { recursive: true, force: true })
  }
})

test('normalizeRoot and samePath follow platform comparison', () => {
  assert.equal(normalizeRoot(''), undefined)
  assert.equal(normalizeRoot(undefined), undefined)
  assert.equal(normalizeRoot('E:\\Work\\X'), 'E:\\Work\\X')
  assert.equal(samePath('E:\\Work\\X', 'E:\\Work\\X'), true)
  if (process.platform === 'win32') assert.equal(samePath('E:\\Work\\X', 'e:\\work\\x'), true)
})

test('a corrupt or misnamed record is ignored, a valid card and message round-trip', async () => {
  const ws = await mkdtemp(join(tmpdir(), 'agent-bus-'))
  try {
    const busDir = resolveBusDir(ws, '.dsh/agent-bus')
    const now = Date.now()
    const card = {
      v: BUS_VERSION, sessionId: '11111111-1111-4111-8111-111111111111', title: 'alpha',
      status: 'idle', workspaceRoot: ws, updatedAt: now,
    }
    await writePeerCard(busDir, card)
    await writeJsonAtomic(join(busDir, 'peers', '22222222-2222-4222-8222-222222222222.json'), { broken: true })
    await writeJsonAtomic(join(busDir, 'peers', 'not-a-valid-name.json'), 'not a card')
    await mkdir(join(busDir, 'peers'), { recursive: true })
    await writeFile(join(busDir, 'peers', '33333333-3333-4333-8333-333333333333.json'), '{not json')

    const cards = await listPeerCards(busDir)
    assert.equal(cards.length, 1)
    assert.equal(cards[0].sessionId, card.sessionId)
    assert.equal(isPeerCard(cards[0]), true)

    const message = {
      v: BUS_VERSION, id: newMessageId(now), from: '11111111-1111-4111-8111-111111111111',
      fromTitle: 'alpha', to: '22222222-2222-4222-8222-222222222222', text: 'hello', sentAt: now,
    }
    const file = await writeBusMessage(busDir, message)
    const written = JSON.parse(await readFile(file, 'utf8'))
    assert.deepEqual(written, message)
    assert.equal(isBusMessage(written), true)
    assert.deepEqual(await listPendingMail(busDir, message.to), [file.split(/[\\/]/).pop()])

    assert.equal(isBusMessage({ ...message, text: '' }), false)
    assert.equal(isBusMessage({ ...message, from: message.to }), false)
    assert.equal(isBusMessage({ ...message, replyTo: '../x' }), false)
    assert.equal(isBusMessage({ ...message, replyTo: 'm-abc-123' }), true)
  } finally {
    await rm(ws, { recursive: true, force: true })
  }
})
