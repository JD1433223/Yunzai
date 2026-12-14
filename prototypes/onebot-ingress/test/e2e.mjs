// Offline verification: real app.js/adapter/loader, temporary config, synthetic peers only.
import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { randomBytes } from 'node:crypto'
import { once } from 'node:events'
import { cp, mkdir, mkdtemp, readFile, rm, symlink, writeFile } from 'node:fs/promises'
import { createServer } from 'node:net'
import { tmpdir } from 'node:os'
import { dirname, join, resolve } from 'node:path'
import { performance } from 'node:perf_hooks'
import { setTimeout as pause } from 'node:timers/promises'
import { fileURLToPath } from 'node:url'
import WebSocket from 'ws'

const project = resolve(dirname(fileURLToPath(import.meta.url)), '../../..')
const executable = resolve(project, 'prototypes/onebot-ingress/target/release/trss-onebot-ingress')
const route = '/OneBotv11'
const local = '127.0.0.1'
const stack = []
const fakeToken = () => randomBytes(24).toString('hex')
const token = fakeToken()
const backendAuth = 'Bearer ' + fakeToken()
const temp = await mkdtemp(join(tmpdir(), 'trss-rust-ingress-e2e-'))
const clientSet = new Set()

async function freePort() {
  const sock = createServer()
  await new Promise((ok, fail) => sock.once('error', fail).listen(0, local, ok))
  const { port } = sock.address()
  await new Promise((ok, fail) => sock.close(e => e ? fail(e) : ok()))
  return port
}
const appPort = await freePort()
let ingressPort = await freePort()
while (ingressPort === appPort) ingressPort = await freePort()
const wsURL = port => `ws://${local}:${port}${route}`
const log = []
let forceClose

function run(binary, args, options) {
  const child = spawn(binary, args, {stdio: ['ignore', 'pipe', 'pipe'], ...options})
  child.on('error', err => log.push(String(err)))
  for (const stream of [child.stdout, child.stderr]) stream.on('data', b => {
    log.push(b.toString().replaceAll(token, '<fixture token>').replaceAll(backendAuth, '<fixture upstream auth>'))
    if (log.length > 200) log.shift()
  })
  stack.push(child)
  return child
}

async function ready(url, child) {
  for (let i = 0; i < 80; i++) {
    if (child.exitCode !== null || child.signalCode) throw Error('test child exited')
    const result = await fetch(url, {signal: AbortSignal.timeout(250)}).catch(() => null)
    if (result?.ok) return
    await pause(75)
  }
  throw Error('Yunzai readiness timed out')
}
function open(url, headers) {
  return new Promise((ok, fail) => {
    const ws = new WebSocket(url, {headers, handshakeTimeout: 4000, perMessageDeflate: false})
    clientSet.add(ws)
    ws.once('close', () => clientSet.delete(ws))
    ws.once('open', () => ok(ws))
    ws.once('error', fail)
  })
}
function denied(url, headers) {
  return new Promise((ok,fail) => {
    const ws = new WebSocket(url, {headers, handshakeTimeout: 4000})
    ws.on('error', fail)
    ws.on('open', () => { ws.terminate();fail(Error('unexpected WebSocket upgrade')) })
    ws.on('unexpected-response', (req, res) => { res.resume(); req.destroy(); ok(res.statusCode) })
  })
}

function mockProtocol(ws, selfId) {
  const calls = []
  const waiting = new Map()
  const fakeData = action => {
    if (action === 'get_login_info') return {user_id: selfId, nickname: 'fixture'}
    if (action === 'get_version_info') return {app_name: 'fixture', app_version: '1.0'}
    if (action === 'get_online_clients') return {clients: []}
    if (/^get_(friend|group|group_member)_list$/.test(action)) return []
    if (action === 'send_msg') return {message_id: 42}
    return {}
  }
  ws.on('message', bytes => {
    const x = JSON.parse(bytes)
    calls.push(x)
    ws.send(JSON.stringify({status:'ok',retcode:0,data:fakeData(x.action),echo:x.echo}))
    if (x.action === 'send_msg') {
      const parts = x.params.message
      const echoed = parts?.findLast(z => z.type === 'text')?.data.text || ''
      const key = echoed.split(':').at(-1)
      waiting.get(key)?.(x)
    }
  })
  ws.send(JSON.stringify({post_type:'meta_event',meta_event_type:'lifecycle',sub_type:'connect',time:1,self_id:selfId}))
  return {
    calls,
    async waitInitialized() {
      for (let i = 0; i < 100; i++) {
        if (calls.some(c => c.action === 'get_group_list') && calls.some(c => c.action==='get_friend_list')) return
        await pause(25)
      }
      throw Error('OneBot lifecycle did not initialize bot')
    },
    async echo(caseId, group = false, withAt = false, binary = false) {
      let timer
      const done = new Promise((ok,fail) => {
        timer=setTimeout(() => fail(Error(`No plugin reply for ${caseId}`)), 3000)
        waiting.set(caseId, ok)
      })
      const raw_message = `#rust入口 ${caseId}`
      const message = [{type:'text',data:{text:raw_message}}]
      if (withAt) message.unshift({type:'at',data:{qq:String(selfId)}})
      const fixture = JSON.stringify({time:1,self_id:selfId,post_type:'message',message_type:group?'group':'private',
        sub_type:group?'normal':'friend',message_id:41,user_id:700000001,group_id:group?700000002:undefined,
        sender:{user_id:700000001,nickname:'合成消息',role:'member'},raw_message,message})
      const since=performance.now()
      ws.send(binary?Buffer.from(fixture):fixture)
      try {
        const reply = await done
        return { action:reply.action, params:reply.params, ms:performance.now()-since }
      } finally { clearTimeout(timer); waiting.delete(caseId) }
    }
  }
}
const normalized = ({action, params}) => ({ action, params })

try {
  for (const dir of ['lib','resources']) await cp(join(project,dir),join(temp,dir),{recursive:true})
  for (const dir of ['renderers','data','temp']) await mkdir(join(temp,dir),{recursive:true})
  for (const file of ['app.js','package.json']) await cp(join(project,file),join(temp,file))
  await cp(join(project,'config/default_config'),join(temp,'config/default_config'),{recursive:true})
  await cp(join(project,'config/default_config'),join(temp,'config/config'),{recursive:true})
  await symlink(join(project,'node_modules'),join(temp,'node_modules'),'dir')
  await mkdir(join(temp,'plugins/adapter'),{recursive:true})
  await cp(join(project,'plugins/adapter/OneBotv11.js'),join(temp,'plugins/adapter/OneBotv11.js'))
  await mkdir(join(temp,'plugins/_offline_ingress_fixture'),{recursive:true})
  await writeFile(join(temp,'plugins/_offline_ingress_fixture/index.js'),`
export default class Fixture extends plugin {
  constructor() { super({ name:'offline only', event:'message', rule:[{reg:/#rust入口\\s+(\\w+)/,fnc:'echo',log:false}] }) }
  async echo(e) {
    const id=e.msg.match(/#rust入口\\s+(\\w+)/)[1]
    await this.reply(` + "`" + `${'$'}{e.message_type}:${'$'}{e.isGroup?e.group_id:e.user_id}:${'$'}{id}` + "`" + `)
  }
}
`)
  await writeFile(join(temp,'config/config/server.yaml'),JSON.stringify({port:appPort,url:`http://127.0.0.1:${appPort}`,auth:{Authorization:backendAuth}}))
  const group = await readFile(join(temp,'config/config/group.yaml'),'utf8')
  await writeFile(join(temp,'config/config/group.yaml'),group.replace(/^(\s*(?:groupCD|singleCD):)\s*\d+/gm,'$1 0'))
  // Keep actual Node bot, loader, adapter, event code and JS plugin. Only Redis
  // is replaced with a process-local fixture, and listening is forced to loopback.
  await writeFile(join(temp,'offline-preload.mjs'),`
import {registerHooks} from 'node:module'
import {Server} from 'node:net'
const listen=Server.prototype.listen
Server.prototype.listen=function(port,...args){return typeof port==='number'?listen.call(this,port,'127.0.0.1',...args):listen.call(this,port,...args)}
registerHooks({load(url,ctx,next){
 if(url.endsWith('/lib/config/redis.js'))return {format:'module',shortCircuit:true,source:`+"\x60"+`export default async function(){
 const v = new Map()
 global.redis={ get:async k=>v.get(k)??null, set:async(k,x)=>v.set(k,x), del:async k=>v.delete(k),
   multi(){return {incrBy(){return this},exec:async()=>[]}} }
 return global.redis
}`+"\x60"+`}
 return next(url,ctx)
}})
`)
  forceClose=setTimeout(()=>{ for(const ws of clientSet)ws.terminate();for(const c of stack)c.kill('SIGKILL') },45000)
  const app = run(process.execPath, ['--import','./offline-preload.mjs','app.js'],{cwd:temp})
  await ready(`http://${local}:${appPort}/status`,app)
  const ingress = run(executable,[],{cwd:project,env:{...process.env,
    INGRESS_LISTEN:`${local}:${ingressPort}`,INGRESS_UPSTREAM:wsURL(appPort),
    INGRESS_TOKEN:token,INGRESS_UPSTREAM_AUTH:backendAuth}})
  for(let i=0;i<100&&!log.some(l=>l.includes('Rust OneBot ingress listening'));i++) await pause(20)

  assert.equal(await denied(wsURL(ingressPort),{}),401)
  assert.equal(await denied(wsURL(ingressPort),{authorization:'Bearer fixture-wrong'}),401)
  assert.equal(await denied(wsURL(ingressPort)+'?extra=fixture',{authorization:'Bearer '+token}),404)

  const directWs = await open(wsURL(appPort),{authorization:backendAuth})
  const viaWs = await open(wsURL(ingressPort),{authorization:'Bearer '+token,'x-self-id':'700000011','x-client-role':'Universal'})
  const direct = mockProtocol(directWs,700000010)
  let via = mockProtocol(viaWs,700000011)
  await Promise.all([direct.waitInitialized(),via.waitInitialized()])
  for(const [id,g,at,bin] of [['private',false,false,false],['group',true,false,false],['at',true,true,false],['binary',false,false,true]]) {
    const [a,b]=await Promise.all([direct.echo(id,g,at,bin),via.echo(id,g,at,bin)])
    assert.deepEqual(normalized(a), normalized(b), id)
    assert.equal(b.params.message.at(-1).data.text,`${g?'group:700000002':'private:700000001'}:${id}`)
  }
  // Ping terminates per hop; the application payload is what passes through.
  const pong=once(viaWs,'pong');viaWs.ping('fixture');assert.equal((await pong)[0].toString(),'fixture')
  const closed=once(viaWs,'close');viaWs.close(1000);await closed
  await pause(35)
  const retryWs=await open(wsURL(ingressPort),{authorization:'Bearer '+token})
  via=mockProtocol(retryWs,700000011)
  await via.waitInitialized()
  assert.deepEqual(normalized(await direct.echo('reconnect')),normalized(await via.echo('reconnect')))
  const h={direct:[],rust:[]}
  // This is a small serial roundtrip timing, not a throughput benchmark.
  const readRss=async pid=>Number((await readFile(`/proc/${pid}/status`,'utf8').catch(()=>'' )).match(/^VmRSS:\s+(\d+) kB/m)?.[1]||0)
  const loopbackRssKiB={node:await readRss(app.pid),rustIngress:await readRss(ingress.pid)}
  for(let j=0;j<65;j++) {
    for(const name of j%2?['rust','direct']:['direct','rust']){
      const reply=await (name==='direct'?direct:via).echo(`bench${j}_${name}`)
      if(j>=5)h[name].push(reply.ms)
    }
  }
  const pct = (arr,n) => [...arr].sort((a,b)=>a-b)[Math.ceil(n*arr.length)-1]
  console.log(JSON.stringify({ok:true, cases:['auth absent','auth wrong','fixed path','lifecycle','private','group','at','binary','echo ack','ping','reconnect'], loopbackSamplesPerPath:60, loopbackRssKiB,
    ms:Object.fromEntries(Object.entries(h).map(([k,v])=>[k,{p50:+pct(v,.5).toFixed(3),p95:+pct(v,.95).toFixed(3)}]))},null,2))
} catch(err) {
  console.error(log.slice(-18).join(''))
  throw err
} finally {
  clearTimeout(forceClose)
  for(const ws of clientSet)ws.terminate()
  await Promise.all(stack.map(async c=>{if(c.exitCode===null&&!c.signalCode){c.kill('SIGKILL');await once(c,'exit').catch(()=>{})}}))
  await rm(temp,{recursive:true,force:true})
}
