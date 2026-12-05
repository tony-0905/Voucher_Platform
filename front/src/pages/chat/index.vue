<template>
  <view class="page">
    <NavBar title="消息">
      <template #right>
        <view class="conn">
          <view class="conn-dot" :class="{ on: connected }" />
          <text class="conn-text">{{ connected ? '在线' : '连接中' }}</text>
        </view>
      </template>
    </NavBar>

    <view v-if="!logged" class="hm-empty">
      <text class="hm-empty-icon">🙈</text>
      <text>登录后查看消息</text>
      <button class="goto-login" @click="goLogin">去登录</button>
    </view>

    <template v-else>
      <view v-for="friend in friends" :key="friend.id" class="friend-row" @click="openChat(friend)">
        <view class="avatar-wrap">
          <image
            v-if="friend.icon"
            class="avatar"
            :src="toImageUrl(friend.icon)"
            mode="aspectFill"
          />
          <view v-else class="avatar avatar-default">👤</view>
          <view v-if="friend.online" class="online-dot" />
        </view>
        <view class="friend-info">
          <text class="friend-name">{{ friend.nickName }}</text>
          <text class="friend-sub">
            {{ lastMessages[friend.id] || (friend.online ? '在线' : '离线') }}
          </text>
        </view>
        <view v-if="friend.unread > 0" class="badge">
          {{ friend.unread > 99 ? '99+' : friend.unread }}
        </view>
      </view>

      <view v-if="!friends.length" class="hm-empty">
        <text class="hm-empty-icon">👥</text>
        <text>还没有好友</text>
        <text class="sub">去别人的主页互相关注，即可开始聊天</text>
      </view>
    </template>
  </view>
</template>

<script setup lang="ts">
import { ref } from 'vue'
import { onHide, onShow, onUnload } from '@dcloudio/uni-app'
import NavBar from '@/components/NavBar.vue'
import type { ChatFriend, ChatMessage } from '@/types'
import { getChatFriends, refreshUnreadBadge } from '@/api/chat'
import { connectChat, isChatConnected, onChatMessage, onChatStatus } from '@/utils/stomp'
import { isLoggedIn } from '@/utils/auth'
import { toImageUrl } from '@/utils/format'

const logged = ref(false)
const friends = ref<ChatFriend[]>([])
const connected = ref(false)
const lastMessages = ref<Record<string, string>>({})

let offMessage: (() => void) | null = null
let offStatus: (() => void) | null = null
let refreshTimer: ReturnType<typeof setTimeout> | null = null

onShow(() => {
  logged.value = isLoggedIn()
  if (!logged.value) return
  connectChat()
  connected.value = isChatConnected()
  unbind()
  offMessage = onChatMessage(onIncoming)
  offStatus = onChatStatus((value) => {
    connected.value = value
  })
  loadFriends()
  refreshUnreadBadge()
})

onHide(unbind)
onUnload(unbind)

function unbind() {
  offMessage?.()
  offStatus?.()
  offMessage = null
  offStatus = null
  if (refreshTimer) {
    clearTimeout(refreshTimer)
    refreshTimer = null
  }
}

async function loadFriends() {
  try {
    friends.value = await getChatFriends()
  } catch (e) {
    // 已统一提示
  }
}

function onIncoming(message: ChatMessage) {
  lastMessages.value[String(message.fromId)] = message.content
  scheduleRefresh()
}

function scheduleRefresh() {
  if (refreshTimer) clearTimeout(refreshTimer)
  refreshTimer = setTimeout(() => {
    loadFriends()
    refreshUnreadBadge()
  }, 300)
}

function openChat(friend: ChatFriend) {
  const name = encodeURIComponent(friend.nickName || '')
  const icon = encodeURIComponent(friend.icon || '')
  uni.navigateTo({
    url: `/pages/chat/detail?friendId=${friend.id}&name=${name}&icon=${icon}`,
  })
}

function goLogin() {
  uni.reLaunch({ url: '/pages/login/index' })
}
</script>

<style scoped lang="scss">
.page {
  padding-bottom: 40rpx;
}

.conn {
  display: flex;
  align-items: center;
}

.conn-dot {
  width: 14rpx;
  height: 14rpx;
  border-radius: 50%;
  background: #cccccc;
  margin-right: 8rpx;
}

.conn-dot.on {
  background: $hm-success;
}

.conn-text {
  font-size: 22rpx;
  color: $hm-text-light;
}

.goto-login {
  margin-top: 30rpx;
  width: 300rpx;
  height: 80rpx;
  line-height: 80rpx;
  background: $hm-primary;
  color: #fff;
  border-radius: 40rpx;
  font-size: 28rpx;
}

.friend-row {
  display: flex;
  align-items: center;
  background: #fff;
  padding: 24rpx;
  border-bottom: 2rpx solid $hm-border;
}

.avatar-wrap {
  position: relative;
  flex-shrink: 0;
}

.avatar {
  width: 96rpx;
  height: 96rpx;
  border-radius: 50%;
  background: #f5f5f5;
}

.avatar-default {
  display: flex;
  align-items: center;
  justify-content: center;
  font-size: 48rpx;
}

.online-dot {
  position: absolute;
  right: 2rpx;
  bottom: 2rpx;
  width: 20rpx;
  height: 20rpx;
  border-radius: 50%;
  background: $hm-success;
  border: 4rpx solid #fff;
}

.friend-info {
  flex: 1;
  margin-left: 24rpx;
  overflow: hidden;
  display: flex;
  flex-direction: column;
}

.friend-name {
  font-size: 30rpx;
  font-weight: 600;
  color: $hm-text-main;
}

.friend-sub {
  margin-top: 10rpx;
  font-size: 24rpx;
  color: $hm-text-light;
  overflow: hidden;
  white-space: nowrap;
  text-overflow: ellipsis;
}

.badge {
  flex-shrink: 0;
  min-width: 36rpx;
  height: 36rpx;
  padding: 0 10rpx;
  border-radius: 18rpx;
  background: $hm-primary;
  color: #fff;
  font-size: 22rpx;
  display: flex;
  align-items: center;
  justify-content: center;
}

.sub {
  display: block;
  margin-top: 12rpx;
  font-size: 24rpx;
  color: #cccccc;
}
</style>
