import { request } from '@/utils/request'
import type { ChatFriend, ChatMessage } from '@/types'

export function getChatFriends() {
  return request<ChatFriend[]>({ url: '/chat/friends' })
}

export function getChatHistory(friendId: number, lastId?: number | string, size = 20) {
  let url = `/chat/history?friendId=${friendId}&size=${size}`
  if (lastId !== undefined && lastId !== null && lastId !== '') {
    url += `&lastId=${lastId}`
  }
  return request<ChatMessage[]>({ url })
}

export function markChatRead(friendId: number) {
  return request<unknown>({ url: `/chat/read/${friendId}`, method: 'PUT' })
}

export function getChatUnread() {
  return request<number>({ url: '/chat/unread' })
}

export async function refreshUnreadBadge(): Promise<void> {
  try {
    const total = await getChatUnread()
    if (total > 0) {
      uni.setTabBarBadge({ index: 2, text: total > 99 ? '99+' : String(total) })
    } else {
      uni.removeTabBarBadge({ index: 2 })
    }
  } catch (e) {
    // 忽略角标刷新失败
  }
}
