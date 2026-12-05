import { Client } from '@stomp/stompjs'

const BASE = 'http://localhost:8081'
const WS_TARGET = process.env.WS_TARGET || 'ws://localhost:8081'

async function api(path, options = {}) {
  const res = await fetch(BASE + path, options)
  return res.json()
}

async function login(phone) {
  await api(`/user/code?phone=${phone}`, { method: 'POST' })
  const body = await api('/user/login', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ phone, code: '898989' }),
  })
  if (!body.success) throw new Error('登录失败: ' + JSON.stringify(body))
  return body.data
}

function connect(token) {
  return new Promise((resolve, reject) => {
    const client = new Client({
      brokerURL: `${WS_TARGET}/ws?token=${encodeURIComponent(token)}`,
      reconnectDelay: 0,
      heartbeatIncoming: 10000,
      heartbeatOutgoing: 10000,
      onConnect: () => resolve(client),
      onStompError: (frame) => reject(new Error('STOMP错误: ' + frame.headers['message'])),
      onWebSocketError: (event) => reject(new Error('WS错误: ' + (event.message || 'unknown'))),
    })
    client.activate()
    setTimeout(() => reject(new Error('连接超时')), 10000)
  })
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms))
}

async function main() {
  const t1 = await login('13686869696')
  const t2 = await login('13838411438')
  console.log('[OK] 两个用户登录成功')

  await api('/follow/2/true', { method: 'PUT', headers: { authorization: t1 } })
  await api('/follow/1/true', { method: 'PUT', headers: { authorization: t2 } })
  console.log('[OK] 已互相关注（好友关系就绪）')

  const clientA = await connect(t1)
  const clientB = await connect(t2)
  console.log('[OK] A/B 双端 STOMP 连接成功')

  const received = []
  const acks = []
  clientB.subscribe('/user/queue/messages', (frame) => received.push(JSON.parse(frame.body)))
  clientA.subscribe('/user/queue/ack', (frame) => acks.push(JSON.parse(frame.body)))
  await sleep(500)

  const tempId = 'e2e-' + Date.now()
  clientA.publish({
    destination: '/app/chat.send',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ toId: 2, content: 'E2E自动化测试消息：你好，可可！', tempId }),
  })
  console.log('--> A 已发送消息给 B（toId=2）')

  await sleep(1500)
  const hit = received.find(
    (m) => m.tempId === tempId || String(m.content).includes('E2E自动化测试')
  )
  if (!hit) throw new Error('B 未收到消息')
  console.log('[OK] B 实时收到消息:', JSON.stringify(hit))

  const ack = acks.find((m) => m.tempId === tempId)
  console.log(ack ? '[OK] A 收到发送回执' : '[WARN] A 未收到回执')

  const unread = await api('/chat/unread', { headers: { authorization: t2 } })
  console.log('[OK] B 的未读总数:', unread.data)

  await clientA.deactivate()
  await clientB.deactivate()
  console.log('=== 聊天链路自动化测试全部通过 ===')
  process.exit(0)
}

main().catch((err) => {
  console.error('[FAIL] 测试失败:', err.message)
  process.exit(1)
})
