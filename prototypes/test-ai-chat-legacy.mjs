// Uses the original Node plugin's actual Sequelize schema in a disposable
// directory, then exercises the native binary with a synthetic OneBot peer.
import assert from 'node:assert/strict'
import { mkdtemp, mkdir, readFile, rm, stat, writeFile } from 'node:fs/promises'
import { spawn, spawnSync } from 'node:child_process'
import { randomBytes } from 'node:crypto'
import { once } from 'node:events'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { fileURLToPath, pathToFileURL } from 'node:url'
import WebSocket from 'ws'

if (!process.argv[2]) throw Error('usage: node prototypes/test-ai-chat-legacy.mjs <path-to-legacy-ai-chat-checkout> [debug|release]')
const plugin = resolve(process.argv[2])
const bins = fileURLToPath(new URL(`./rust-plugins/target/${process.argv[3] || 'debug'}/`, import.meta.url))
const fixture = await mkdtemp(join(tmpdir(), 'trss-legacy-e2e-'))
const source = join(fixture, 'plugins', 'ai-chat-plugin')
const snapshot = join(fixture, 'native-state')
const bot = 700
const key = randomBytes(30).toString('hex')
const sockets = [], children = []
const env = { ...process.env, RUST_PLUGINS_BIND: '127.0.0.1:0', RUST_AI_PROVIDER: 'fake',
  RUST_PLUGINS_TOKEN: key, RUST_PLUGINS_ALLOW_NO_AUTH: '0', RUST_AI_ALLOW_USERS: '721',
  RUST_AI_ALLOW_GROUPS: '721,722', RUST_AI_ENGAGEMENT: 'explicit', RUST_AI_LEGACY_SNAPSHOT: snapshot }
for (const setting of ['RUST_AI_LEGACY_CONFIG','RUST_AI_LEGACY_KNOWLEDGE']) delete env[setting]

async function initializeOriginal() {
  process.chdir(fixture)
  globalThis.logger = { info() {}, warn() {}, debug() {}, error(m) { throw Error(m) } }
  const db = await import(pathToFileURL(join(plugin,'components','MemoryDatabase.js')))
  await db.initDatabase()
  try {
    await db.MemoryEntry.bulkCreate([
      { scope: 'user_721', category: 'fact', content: '常喝金骏眉红茶', keywords:'金骏眉,红茶' },
      { scope: 'group_722', category: 'fact', content: '722 群专用的金骏眉', keywords:'金骏眉' },
      { scope: 'global', category: 'fact', content: '不能加载的金骏眉', keywords:'金骏眉' },
    ], { validate: true })
    await db.UserProfile.create({ userId:'user_721', nickname:'合成画像', messageCount:5 })
    await db.ConversationSummary.create({ scope:'user_721',date:'2026-01-01', summary:'合成私聊摘要',messageCount:3 })
    await db.sequelize.query("INSERT INTO memory_session_drafts(scope,started,last_seen,count,first_line,recent) VALUES ('user_721',1,2,1,'draft','')")
  } finally { await db.sequelize.close() }
  await mkdir(join(source,'config','profiles'), {recursive:true})
  await writeFile(join(source,'config','profiles','721.md'),'# 合成画像，无真实用户内容')
  await mkdir(join(source,'config','config'), {recursive:true})
  await mkdir(join(source,'config','default_config'), {recursive:true})
  await writeFile(join(source,'config','default_config','ai-chat.yaml'),
    await readFile(join(plugin,'config','default_config','ai-chat.yaml')))
  await writeFile(join(source,'config','config','ai-chat.yaml'),'quiet_hours: {enabled: false}\nfilter: {white_groups: [721, 722]}\n')
  await writeFile(join(source,'config','scheduler-tasks.json'),'[{"id":"fixture","type":"text","enabled":true}]')
}

async function start() {
  const child = spawn(join(bins,'trss-rust-plugins'), [], { env, stdio:['ignore','ignore','pipe'] })
  children.push(child)
  let output = ''
  const url = await new Promise((ok, bad) => {
    const timer = setTimeout(() => bad(Error('startup timeout')), 5000)
    child.once('error', e => { clearTimeout(timer); bad(e) })
    child.once('exit', c => { clearTimeout(timer); bad(Error(`fixture exit ${c} ${output}`)) })
    child.stderr.on('data', data => {
      output += data
      const m = output.match(/listening at ws:\/\/(127\.0\.0\.1:\d+)\/OneBotv11/)
      if (m) { clearTimeout(timer); ok(`ws://${m[1]}/OneBotv11`) }
    })
  })
  return {child,url}
}

async function dial(url, id) {
  const ws = new WebSocket(url,{headers:{
    authorization:`Bearer ${key}`,'x-self-id':String(id),'x-client-role':'Universal'
  },handshakeTimeout:2500})
  sockets.push(ws)
  await once(ws,'open')
  return ws
}

async function turn(ws, id, chat, ack) {
  const done = new Promise((ok,bad) => {
    const timer = setTimeout(() => bad(Error('no native reply')), 4000)
    ws.once('message', bytes => {
      clearTimeout(timer)
      try { ok(JSON.parse(bytes)) } catch (error) { bad(error) }
    })
  })
  ws.send(JSON.stringify({post_type:'message',self_id:bot,user_id:721,message_id:id,
    message_type:chat?'group':'private',sub_type:chat?'normal':'friend',group_id:chat||undefined,
    message:[{type:'text',data:{text:'#ai 你记得金骏眉吗？'}}]}))
  const result = await done
  assert.equal(result.action,'send_msg')
  if (ack !== null) ws.send(JSON.stringify({retcode:ack?0:100,status:ack?'ok':'failed',echo:result.echo}))
  return result.params.message[0].data.text
}
async function stop(child) {
  if (child.exitCode !== null || child.signalCode) return
  const closed = once(child,'exit')
  child.kill('SIGTERM')
  await closed
}

const dbPath = join(source,'config','memory.db')
try {
  await initializeOriginal()
  const before = await readFile(dbPath)
  const rejected = spawnSync(join(bins,'trss-rust-plugins'),[],{env:{...env,RUST_PLUGINS_TOKEN:'',RUST_PLUGINS_ALLOW_NO_AUTH:'1'}, timeout:4000})
  assert.notEqual(rejected.status,0)
  const migrated = spawnSync(join(bins,'migrate-ai-chat'),[source,snapshot,String(bot)],{encoding:'utf8', timeout:5000})
  assert.equal(migrated.status,0,migrated.stderr)
  assert.deepEqual(await readFile(dbPath),before)
  const first = await start()
  await assert.rejects(dial(first.url,bot+1))
  const ws = await dial(first.url,bot)
  assert.match(await turn(ws,1,undefined,true), /历史 0 轮，参考 3 条/)
  assert.match(await turn(ws,2,721,true), /历史 0 轮\]/)
  assert.match(await turn(ws,3,722,false), /历史 0 轮，参考 1 条/)
  // Same-scope follow-up also verifies the first ACK reached SQLite before restart.
  assert.match(await turn(ws,4,undefined,null), /历史 1 轮，参考 3 条/)
  ws.terminate()
  await stop(first.child)
  const second = await start()
  const after = await dial(second.url,bot)
  assert.match(await turn(after,5,undefined,true), /历史 1 轮，参考 3 条/)
  assert.match(await turn(after,6,722,true), /历史 0 轮，参考 1 条/)
  assert.deepEqual(await readFile(dbPath),before)
  assert.equal((await stat(join(snapshot,'rust-turns.db'))).mode & 0o777,0o600)
  console.log('Node schema -> snapshot -> OneBot recall, denied foreign bot, group/private isolation, restart/ACK and unchanged Node DB: passed')
} finally {
  for (const ws of sockets) ws.terminate()
  await Promise.all(children.map(stop))
  process.chdir(tmpdir())
  await rm(fixture, {recursive:true,force:true})
}
