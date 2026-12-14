import assert from 'node:assert/strict'
import { collect } from './export-ai-chat-redis.mjs'
const commands = []
const fake = {}
for (const command of ['get','pTTL','hGetAll']) fake[command] = key => { commands.push([command,key]); return fake }
fake.exec = async () => ['test trace',1000,{m:'cool-down'},-1]
const data = await collect({multi:()=>fake},5_000)
assert.deepEqual(commands, [
  ['get','ai-chat:traces'], ['pTTL','ai-chat:traces'],
  ['hGetAll','ai-chat:health'], ['pTTL','ai-chat:health'],
])
assert.equal(data.keys['ai-chat:traces'].expires_at_ms,6_000)
assert.equal(data.keys['ai-chat:health'].expires_at_ms,null)
fake.exec = async () => [null,-2,{},-2]
const absent = await collect({multi:()=>fake})
assert.equal(absent.keys['ai-chat:traces'],null)
assert.equal(absent.keys['ai-chat:health'],null)
console.log('legacy Redis read set and TTL export: passed (mock)')
