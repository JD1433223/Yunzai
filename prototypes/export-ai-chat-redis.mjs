// Read the two legacy RedisAdapter state keys; never attach/configure Redis in
// the native runtime and never restore TTLs or state automatically.
import { open } from 'node:fs/promises'
import { join, resolve } from 'node:path'
import { pathToFileURL } from 'node:url'
import { createClient } from 'redis'

export async function collect(client, now = Date.now()) {
  // One read-only transaction prevents mixing a value with another version's TTL.
  const [traces, tracesTtl, health, healthTtl] = await client.multi()
    .get('ai-chat:traces').pTTL('ai-chat:traces')
    .hGetAll('ai-chat:health').pTTL('ai-chat:health').exec()
  const make = (type, value, ttl) => ttl === -2 ? null : {
    type, value, expires_at_ms: ttl === -1 ? null : now + ttl
  }
  return { version: 1, captured_at_ms: now, keys: {
    'ai-chat:traces': make('string',traces,tracesTtl),
    'ai-chat:health': make('hash',health,healthTtl)
  }}
}
async function main() {
  const output = process.argv[2]
  if (!output || process.argv.length !== 3) throw Error('usage: node prototypes/export-ai-chat-redis.mjs <snapshot-directory>')
  const url = new URL(process.env.AI_CHAT_LEGACY_REDIS_URL || 'redis://127.0.0.1:6379/0')
  if (url.protocol !== 'redis:' || !['127.0.0.1','[::1]','localhost'].includes(url.hostname)) {
    throw Error('use the original host and a local Redis URL via AI_CHAT_LEGACY_REDIS_URL')
  }
  const marker = await open(join(output,'.ai-chat-rust-snapshot-v1'),'r')
  await marker.close()
  const client = createClient({url:url.toString(),socket:{connectTimeout:2500,reconnectStrategy:false}})
  client.on('error', () => {}) // never echo URLs, passwords, or archived contents
  const fail = setTimeout(() => { client.disconnect().catch(() => {}); }, 5000)
  try {
    await client.connect()
    const snapshot = await collect(client)
    const file = await open(join(output,'legacy-redis-state.json'),'wx',0o600)
    try { await file.writeFile(JSON.stringify(snapshot) + '\n'); await file.sync() }
    finally { await file.close() }
    console.log('Redis health/traces archived. The source was not modified.')
  } finally {
    clearTimeout(fail)
    if (client.isOpen) await client.disconnect()
  }
}
if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) {
  main().catch(() => { console.error('Redis export failed: check the local connection, snapshot directory, and destination file. No Redis writes attempted.'); process.exitCode=1 })
}
