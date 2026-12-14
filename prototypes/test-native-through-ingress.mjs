// Cross-lane routing smoke: direct native host and same host through the optional ingress.
import assert from 'node:assert/strict'
import {spawn} from 'node:child_process'
import {randomBytes} from 'node:crypto'
import {once} from 'node:events'
import {dirname,join,resolve} from 'node:path'
import {fileURLToPath} from 'node:url'
import WebSocket from 'ws'

const base=dirname(fileURLToPath(import.meta.url))
const exe=(folder,bin)=>resolve(base,folder,'target','release',bin)
const children=[]
const sockets=[]
const token=()=>randomBytes(24).toString('hex')
const nativeKey=token(), edgeKey=token()
function start(bin,args) {
  const child=spawn(bin,[],{cwd:base, env:{...process.env,...args},stdio:['ignore','ignore','pipe']})
  children.push(child)
  let printed=''
  return new Promise((ok, fail)=>{
    const timer=setTimeout(()=>fail(Error('fixture startup timed out')),5000)
    child.once('error',e=>{clearTimeout(timer);fail(e)})
    child.once('exit',code=>{clearTimeout(timer);fail(Error(`fixture quit (${code})`))})
    child.stderr.on('data',s=>{
      printed+=s
      const m=printed.match(/listening (?:at ws:\/\/|on )(127\.0\.0\.1:\d+)\/OneBotv11/)
      if(m){clearTimeout(timer);ok(`ws://${m[1]}/OneBotv11`)}
    })
  })
}
async function dial(target,secret,bot) {
  const ws=new WebSocket(target,{headers:{authorization:`Bearer ${secret}`,'x-self-id':String(bot),'x-client-role':'Universal'},handshakeTimeout:4500})
  sockets.push(ws);await once(ws,'open');return ws
}
async function turn(ws,bot,id,prompt,group) {
  const done=new Promise((ok,bad)=>{
    const timer=setTimeout(()=>bad(Error('native plugin reply timeout')),3000)
    ws.once('message',msg=>{clearTimeout(timer);try{ok(JSON.parse(msg))}catch(e){bad(e)}})
  })
  ws.send(JSON.stringify({post_type:'message',self_id:bot,user_id:7,message_id:id,
    message_type:group?'group':'private',sub_type:group?'normal':'friend',group_id:group||undefined,
    message:[{type:'text',data:{text:`#ai ${prompt}`}}]}))
  const x=await done
  assert.equal(x.action,'send_msg')
  assert.equal(typeof x.echo,'string')
  ws.send(JSON.stringify({status:'ok',retcode:0,echo:x.echo}))
  return x.params
}

try {
  const native=await start(exe('rust-plugins','trss-rust-plugins'),{RUST_PLUGINS_BIND:'127.0.0.1:0',RUST_PLUGINS_TOKEN:nativeKey,
    RUST_PLUGINS_ALLOW_NO_AUTH:'0',RUST_AI_PROVIDER:'fake',RUST_AI_ALLOW_GROUPS:'31',RUST_AI_ALLOW_USERS:'7'})
  const edge=await start(exe('onebot-ingress','trss-onebot-ingress'),{INGRESS_LISTEN:'127.0.0.1:0',
    INGRESS_UPSTREAM:native,INGRESS_TOKEN:edgeKey,INGRESS_UPSTREAM_AUTH:`Bearer ${nativeKey}`})
  const direct=await dial(native,nativeKey,401)
  const through=await dial(edge,edgeKey,402)
  const a=await turn(direct,401,1,'合成群消息',31)
  const b=await turn(through,402,1,'合成群消息',31)
  assert.deepEqual(a,b)
  assert.equal(b.group_id,31)
  const second=await turn(through,402,2,'合成追问',31)
  assert.match(second.message[0].data.text,/历史 1 轮/)
  const privateSession=await turn(through,402,1,'合成私聊')
  assert.equal(privateSession.user_id,7)
  assert.match(privateSession.message[0].data.text,/历史 0 轮/)
  console.log('native direct/ingress parity, upstream credential separation, exact echo ACK, group/private isolation: passed')
} finally {
  for(const ws of sockets)ws.terminate()
  await Promise.all(children.map(async child=>{
    if(child.exitCode===null&&!child.signalCode){child.kill('SIGKILL');await once(child,'exit').catch(()=>{})}
  }))
}
