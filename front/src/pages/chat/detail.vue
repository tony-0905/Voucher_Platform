<template>
  <view class="page">
    <NavBar :title="friendName" />

    <scroll-view
      class="msg-list"
      scroll-y
      :scroll-into-view="scrollTarget"
      scroll-with-animation
      @scrolltoupper="onLoadMore"
    >
      <view v-if="loadingTop" class="hm-loading">加载历史消息...</view>
      <view
        v-for="message in messages"
        :id="'msg-' + message.key"
        :key="message.key"
        class="msg-row"
        :class="{ self: isSelf(message) }"
      >
        <image
          v-if="!isSelf(message) && friendAvatar"
          class="msg-avatar"
          :src="friendAvatar"
          mode="aspectFill"
        />
        <view
          class="bubble"
          :class="{ self: isSelf(message), failed: message.failed, sending: message.sending }"
        >
          <text class="bubble-text">{{ message.content }}</text>
        </view>
      </view>
      <view v-if="!messages.length && !loadingTop" class="hm-empty">
        <text class="hm-empty-icon">👋</text>
        <text>打个招呼吧</text>
      </view>
    </scroll-view>

    <view class="input-bar">
      <input
        v-model="draft"
        class="msg-input"
        placeholder="说点什么..."
        confirm-type="send"
        @confirm="onSend"
      />
      <button class="send-btn" :disabled="!draft.trim()" @click="onSend">发送</button>
    </view>
  </view>
</template>

<script setup lang="ts">
import { computed, nextTick, ref } from 'vue'
import { onLoad, onUnload } from '@dcloudio/uni-app'
import NavBar from '@/components/NavBar.vue'
import type { ChatMessage } from '@/types'
import { getChatHistory, markChatRead, refreshUnreadBadge } from '@/api/chat'
import {
  connectChat,
  isChatConnected,
  onChatAck,
  onChatError,
  onChatMessage,
  onChatStatus,
  sendChatMessage,
} from '@/utils/stomp'
import { getMe } from '@/api/user'
import { getCachedUser, isLoggedIn, setCachedUser } from '@/utils/auth'
import { toImageUrl } from '@/utils/format'

interface UiMessage {
  key: string
  id?: number | string
  tempId?: string
  fromId: number
  toId: number
  content: string
  createTime?: string
  sending?: boolean
  failed?: boolean
}

const friendId = ref(0)
const friendName = ref('聊天')
const friendIcon = ref('')
const messages = ref<UiMessage[]>([])
const draft = ref('')
const loadingTop = ref(false)
const connected = ref(false)
const scrollTarget = ref('')
const myId = ref(0)

let offMessage: (() => void) | null = null
let offAck: (() => void) | null = null
let offError: (() => void) | null = null
let offStatus: (() => void) | null = null

const friendAvatar = computed(() => toImageUrl(friendIcon.value))

onLoad(async (query) => {
  if (!isLoggedIn()) {
    uni.reLaunch({ url: '/pages/login/index' })
    return
  }
  friendId.value = Number(query?.friendId || 0)
  friendName.value = decodeURIComponent((query?.name as string) || '聊天')
  friendIcon.value = decodeURIComponent((query?.icon as string) || '')

  const cached = getCachedUser()
  if (cached) {
    myId.value = cached.id
  } else {
    try {
      const me = await getMe()
      myId.value = me.id
      setCachedUser(me)
    } catch (e) {
      // 已统一提示
    }
  }

  connectChat()
  connected.value = isChatConnected()
  offMessage = onChatMessage(onIncoming)
  offAck = onChatAck(onAck)
  offError = onError
  offStatus = onChatStatus((value) => {
    connected.value = value
  })

  await loadHistory()
  await markRead()
})

onUnload(() => {
  offMessage?.()
  offAck?.()
  offError?.()
  offStatus?.()
})

async function loadHistory(lastId?: number | string) {
  loadingTop.value = true
  try {
    const list = await getChatHistory(friendId.value, lastId, 30)
    const ui = list.map(toUiMessage).reverse()
    if (lastId !== undefined) {
      messages.value = ui.concat(messages.value)
    } else {
      messages.value = ui
      scrollToBottom()
    }
  } catch (e) {
    // 已统一提示
  } finally {
    loadingTop.value = false
  }
}

function toUiMessage(message: ChatMessage): UiMessage {
  return {
    key: String(message.id ?? message.tempId ?? Math.random()),
    id: message.id,
    tempId: message.tempId,
    fromId: message.fromId,
    toId: message.toId,
    content: message.content,
    createTime: message.createTime,
  }
}

function isSelf(message: UiMessage) {
  return message.fromId === myId.value
}

function onIncoming(message: ChatMessage) {
  if (message.fromId !== friendId.value) return
  if (
    message.id !== undefined &&
    messages.value.some((item) => String(item.id) === String(message.id))
  ) {
    return
  }
  messages.value.push(toUiMessage(message))
  scrollToBottom()
  markRead()
}

function onAck(message: ChatMessage) {
  const index = messages.value.findIndex((item) => item.tempId && item.tempId === message.tempId)
  if (index === -1) return
  messages.value[index] = toUiMessage(message)
}

function onError(text: string) {
  const sending = [...messages.value].reverse().find((item) => item.sending)
  if (sending) {
    sending.sending = false
    sending.failed = true
  }
  uni.showToast({ title: text, icon: 'none' })
}

function onSend() {
  const content = draft.value.trim()
  if (!content) return
  if (!isLoggedIn()) {
    uni.reLaunch({ url: '/pages/login/index' })
    return
  }
  const tempId = `c-${Date.now()}-${Math.floor(Math.random() * 10000)}`
  messages.value.push({
    key: tempId,
    tempId,
    fromId: myId.value,
    toId: friendId.value,
    content,
    sending: true,
  })
  draft.value = ''
  scrollToBottom()

  if (!sendChatMessage(friendId.value, content, tempId)) {
    uni.showToast({ title: '连接中，请稍后重试', icon: 'none' })
    connectChat()
    const target = messages.value.find((item) => item.tempId === tempId)
    if (target) {
      target.sending = false
      target.failed = true
    }
  }
}

function onLoadMore() {
  const oldest = messages.value.find((item) => item.id !== undefined)
  if (!oldest || loadingTop.value) return
  loadHistory(oldest.id)
}

function scrollToBottom() {
  const last = messages.value[messages.value.length - 1]
  if (!last) return
  nextTick(() => {
    scrollTarget.value = ''
    nextTick(() => {
      scrollTarget.value = `msg-${last.key}`
    })
  })
}

async function markRead() {
  try {
    await markChatRead(friendId.value)
    refreshUnreadBadge()
  } catch (e) {
    // 忽略已读上报失败
  }
}
</script>

<style scoped lang="scss">
.page {
  height: 100vh;
  display: flex;
  flex-direction: column;
  background: $hm-bg;
}

.msg-list {
  flex: 1;
  min-height: 0;
  padding: 20rpx;
  box-sizing: border-box;
}

.msg-row {
  display: flex;
  align-items: flex-start;
  margin-bottom: 24rpx;
}

.msg-row.self {
  flex-direction: row-reverse;
}

.msg-avatar {
  width: 72rpx;
  height: 72rpx;
  border-radius: 50%;
  background: #eee;
  flex-shrink: 0;
}

.bubble {
  max-width: 70%;
  margin-left: 16rpx;
  padding: 18rpx 24rpx;
  background: #fff;
  border-radius: 16rpx;
  word-break: break-all;
}

.msg-row.self .bubble {
  margin-left: 0;
  margin-right: 16rpx;
}

.bubble.self {
  background: $hm-primary;
}

.bubble.sending {
  opacity: 0.7;
}

.bubble.failed {
  background: #f2f2f2;
}

.bubble-text {
  font-size: 28rpx;
  line-height: 1.6;
  color: $hm-text-main;
}

.bubble.self .bubble-text {
  color: #fff;
}

.input-bar {
  flex-shrink: 0;
  display: flex;
  align-items: center;
  padding: 16rpx 20rpx calc(16rpx + env(safe-area-inset-bottom));
  background: #fff;
  border-top: 2rpx solid $hm-border;
}

.msg-input {
  flex: 1;
  height: 76rpx;
  background: #f5f5f5;
  border-radius: 38rpx;
  padding: 0 28rpx;
  font-size: 28rpx;
}

.send-btn {
  flex: none;
  margin-left: 16rpx;
  height: 76rpx;
  line-height: 76rpx;
  padding: 0 36rpx;
  font-size: 28rpx;
  color: #fff;
  background: $hm-primary;
  border-radius: 38rpx;
}

.send-btn[disabled] {
  background: #f0b9a4;
  color: #fff;
}
</style>
