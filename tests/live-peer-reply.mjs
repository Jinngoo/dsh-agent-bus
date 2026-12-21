/**
 * Manual end-to-end helper: emulates a peer agent hosted by ANOTHER DSH process.
 * It writes one presence card for itself, waits for one message in its mailbox,
 * prints it, and writes a reply into the sender's mailbox.
 *
 * Usage:
 *   node tests/live-peer-reply.mjs <workspaceRoot> <peerSessionId> <replyText> [busRelDir]
 */
import { mkdir, readdir, readFile, writeFile } from 'node:fs/promises'
import { join, resolve } from 'node:path'

const [workspaceRoot, peerId, replyText = '收到', busRelDir = '.dsh/agent-bus'] = process.argv.slice(2)
if (!workspaceRoot || !peerId) {
  console.error('usage: node tests/live-peer-reply.mjs <workspaceRoot> <peerSessionId> <replyText> [busRelDir]')
  process.exit(2)
}
const busDir = resolve(workspaceRoot, busRelDir)
const outbox = join(busDir, 'mail', peerId)
const peers = join(busDir, 'peers')
await mkdir(peers, { recursive: true })

// Presence card first: the other DSH process's plugin would keep refreshing it.
await writeFile(join(peers, `${peerId}.json`), JSON.stringify({
  v: 1, sessionId: peerId, title: '外部进程测试同伴', status: 'running', origin: null,
  workspaceRoot: resolve(workspaceRoot), cwd: resolve(workspaceRoot), pid: 424242, host: 'other-host',
  startedAt: Date.now(), updatedAt: Date.now(),
}), 'utf8')
console.log(`[peer ${peerId}] presence card written under ${peers}`)

const deadline = Date.now() + 30_000
let name
for (;;) {
  let names = []
  try { names = await readdir(outbox) } catch { /* mailbox may not exist yet */ }
  const found = names.find(entry => entry.endsWith('.json'))
  if (found) { name = found; break }
  if (Date.now() > deadline) {
    console.error(`[peer ${peerId}] no message arrived within 30s`)
    process.exit(1)
  }
  await new Promise(r => setTimeout(r, 100))
}
const message = JSON.parse(await readFile(join(outbox, name), 'utf8'))
console.log(`[peer ${peerId}] received message ${message.id} from ${message.from}: ${message.text}`)

const reply = {
  v: 1,
  id: `m-${Date.now().toString(36)}-beef1234`,
  from: peerId,
  fromTitle: '外部进程测试同伴',
  to: message.from,
  text: replyText,
  sentAt: Date.now(),
  replyTo: message.id,
}
const replyBox = join(busDir, 'mail', message.from)
await mkdir(replyBox, { recursive: true })
const replyName = `${String(reply.sentAt).padStart(14, '0')}-abcdef12.json`
await writeFile(join(replyBox, replyName), JSON.stringify(reply), 'utf8')
console.log(`[peer ${peerId}] replied ${reply.id} -> replyTo ${message.id}`)
