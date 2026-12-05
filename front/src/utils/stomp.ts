import { Client, type IMessage } from '@stomp/stompjs'
import { wsUrl } from '@/config'
import type { ChatMessage } from '@/types'
import { getToken, isLoggedIn } from '@/utils/auth'

type MessageHandler = (message: ChatMessage) => void
type ErrorHandler = (message: string) => void
type StatusHandler = (connected: boolean) => void

const messageHandlers = new Set<MessageHandler>()
const ackHandlers = new Set<MessageHandler>()
const errorHandlers = new Set<ErrorHandler>()
const statusHandlers = new Set<StatusHandler>()

let client: Client | null = null

export function isChatConnected(): boolean {
  return !!client && client.connected
}

export function connectChat(): void {
  if (!isLoggedIn()) return
  if (client) {
    if (!client.active) {
      client.activate()
    }
    return
  }

  client = new Client({
    brokerURL: wsUrl(getToken()),
    reconnectDelay: 5000,
    heartbeatIncoming: 10000,
    heartbeatOutgoing: 10000,
    onConnect: () => {
      client?.subscribe('/user/queue/messages', (frame) =>
        dispatchMessage(frame, messageHandlers)
      )
      client?.subscribe('/user/queue/ack', (frame) => dispatchMessage(frame, ackHandlers))
      client?.subscribe('/user/queue/errors', (frame) => {
        errorHandlers.forEach((handler) => handler(frame.body || '消息发送失败'))
      })
      client?.publish({ destination: '/app/chat.sync', body: '{}' })
      statusHandlers.forEach((handler) => handler(true))
    },
    onWebSocketClose: () => {
      statusHandlers.forEach((handler) => handler(false))
    },
    onStompError: (frame) => {
      errorHandlers.forEach((handler) => handler(frame.headers['message'] || '聊天连接异常'))
    },
  })
  client.activate()
}

export function disconnectChat(): void {
  if (client) {
    client.deactivate()
    client = null
  }
  statusHandlers.forEach((handler) => handler(false))
}

export function sendChatMessage(toId: number, content: string, tempId: string): boolean {
  if (!client || !client.connected) return false
  client.publish({
    destination: '/app/chat.send',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ toId, content, tempId }),
  })
  return true
}

export function onChatMessage(handler: MessageHandler): () => void {
  messageHandlers.add(handler)
  return () => messageHandlers.delete(handler)
}

export function onChatAck(handler: MessageHandler): () => void {
  ackHandlers.add(handler)
  return () => ackHandlers.delete(handler)
}

export function onChatError(handler: ErrorHandler): () => void {
  errorHandlers.add(handler)
  return () => errorHandlers.delete(handler)
}

export function onChatStatus(handler: StatusHandler): () => void {
  statusHandlers.add(handler)
  return () => statusHandlers.delete(handler)
}

function dispatchMessage(frame: IMessage, handlers: Set<MessageHandler>) {
  try {
    const message = JSON.parse(frame.body) as ChatMessage
    handlers.forEach((handler) => handler(message))
  } catch (e) {
    // 忽略无法解析的消息帧
  }
}
