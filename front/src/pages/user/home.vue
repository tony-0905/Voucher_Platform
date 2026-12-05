<template>
  <view class="page">
    <NavBar :title="user?.nickName || '用户主页'" />

    <template v-if="user">
      <view class="header">
        <view class="header-top">
          <image v-if="user.icon" class="avatar" :src="toImageUrl(user.icon)" mode="aspectFill" />
          <view v-else class="avatar avatar-default">👤</view>
          <view class="header-info">
            <text class="nick">{{ user.nickName }}</text>
            <text v-if="info?.city" class="city-tag">{{ info.city }}</text>
          </view>
          <view v-if="!isMe" class="follow-btn" :class="{ followed }" @click="onFollow">
            {{ followed ? '已关注' : '关注' }}
          </view>
        </view>
        <view class="intro">
          <text class="intro-text">{{ info?.introduce || '这个人很懒，什么都没写' }}</text>
        </view>
        <view v-if="!isMe" class="friend-tip">互相关注后，即可在「消息」里聊天</view>
      </view>

      <view class="tabs">
        <view
          v-for="tab in tabs"
          :key="tab.key"
          class="tab"
          :class="{ active: activeTab === tab.key }"
          @click="activeTab = tab.key"
        >
          <text class="tab-label">{{ tab.label }}</text>
          <view v-if="activeTab === tab.key" class="tab-line" />
        </view>
      </view>

      <view v-if="activeTab === 'blogs'" class="tab-content">
        <view v-for="blog in blogs" :key="blog.id" class="blog-row" @click="goBlog(blog)">
          <image v-if="cover(blog)" class="blog-row-img" :src="cover(blog)" mode="aspectFill" />
          <view v-else class="blog-row-img blog-row-ph">📝</view>
          <view class="blog-row-body">
            <text class="blog-row-title">{{ blog.title || '无标题笔记' }}</text>
            <text class="blog-row-time">{{ formatTime(blog.createTime) }}</text>
          </view>
        </view>
        <view v-if="!blogs.length" class="hm-empty">
          <text class="hm-empty-icon">📝</text>
          <text>TA 还没有发布笔记</text>
        </view>
      </view>

      <view v-else class="hm-empty">
        <text class="hm-empty-icon">👥</text>
        <text class="empty-line">{{ emptyText }}</text>
      </view>
    </template>

    <view v-else-if="loading" class="hm-loading">加载中...</view>
  </view>
</template>

<script setup lang="ts">
import { computed, ref } from 'vue'
import { onLoad } from '@dcloudio/uni-app'
import NavBar from '@/components/NavBar.vue'
import type { Blog, UserDTO, UserInfo } from '@/types'
import { getMe, getUser, getUserInfo } from '@/api/user'
import { getBlogsOfUser } from '@/api/blog'
import { followUser, isFollowed } from '@/api/follow'
import { getCachedUser, isLoggedIn, setCachedUser } from '@/utils/auth'
import { firstImage, formatTime, toImageUrl } from '@/utils/format'

type TabKey = 'blogs' | 'fans' | 'follows'

const userId = ref(0)
const user = ref<UserDTO | null>(null)
const info = ref<UserInfo | null>(null)
const blogs = ref<Blog[]>([])
const followed = ref(false)
const loading = ref(false)
const myId = ref(0)
const activeTab = ref<TabKey>('blogs')

const isMe = computed(() => myId.value > 0 && userId.value === myId.value)

const tabs = computed(() => [
  { key: 'blogs' as TabKey, label: `笔记(${blogs.value.length})` },
  { key: 'fans' as TabKey, label: `粉丝(${info.value?.fans ?? 0})` },
  { key: 'follows' as TabKey, label: `关注(${info.value?.followee ?? 0})` },
])

const emptyText = computed(() => {
  if (activeTab.value === 'fans') {
    return `粉丝列表接口暂未开放，当前粉丝 ${info.value?.fans ?? 0} 位`
  }
  return `关注列表接口暂未开放，当前关注 ${info.value?.followee ?? 0} 位`
})

onLoad(async (query) => {
  userId.value = Number(query?.id || 0)
  if (!userId.value) return
  loading.value = true
  try {
    await loadMyId()
    user.value = (await getUser(userId.value)) || null
    info.value = (await getUserInfo(userId.value)) || null
    blogs.value = await getBlogsOfUser(userId.value, 1)
    if (isLoggedIn() && !isMe.value) {
      followed.value = await isFollowed(userId.value)
    }
  } catch (e) {
    // 已统一提示
  } finally {
    loading.value = false
  }
})

async function loadMyId() {
  if (!isLoggedIn()) return
  const cached = getCachedUser()
  if (cached) {
    myId.value = cached.id
    return
  }
  const me = await getMe()
  myId.value = me.id
  setCachedUser(me)
}

async function onFollow() {
  if (!isLoggedIn()) {
    uni.showToast({ title: '请先登录', icon: 'none' })
    setTimeout(() => uni.reLaunch({ url: '/pages/login/index' }), 500)
    return
  }
  if (isMe.value) return
  try {
    const target = !followed.value
    await followUser(userId.value, target)
    followed.value = target
    uni.showToast({ title: target ? '关注成功，TA 回关后即可聊天' : '已取消关注', icon: 'none' })
  } catch (e) {
    // 已统一提示
  }
}

function cover(blog: Blog) {
  return firstImage(blog.images)
}

function goBlog(blog: Blog) {
  uni.navigateTo({ url: `/pages/blog/detail?id=${blog.id}` })
}
</script>

<style scoped lang="scss">
.page {
  padding-bottom: 60rpx;
}

.header {
  background: #fff;
  padding: 30rpx 24rpx 24rpx;
}

.header-top {
  display: flex;
  align-items: center;
}

.avatar {
  width: 120rpx;
  height: 120rpx;
  border-radius: 50%;
  background: #f5f5f5;
}

.avatar-default {
  display: flex;
  align-items: center;
  justify-content: center;
  font-size: 60rpx;
}

.header-info {
  flex: 1;
  margin-left: 24rpx;
  display: flex;
  flex-direction: column;
  overflow: hidden;
}

.nick {
  font-size: 34rpx;
  font-weight: 700;
}

.city-tag {
  margin-top: 10rpx;
  align-self: flex-start;
  font-size: 22rpx;
  color: $hm-text-sub;
  background: #f5f5f5;
  border-radius: 6rpx;
  padding: 4rpx 14rpx;
}

.follow-btn {
  flex-shrink: 0;
  font-size: 26rpx;
  color: #fff;
  background: $hm-primary;
  border-radius: 28rpx;
  padding: 12rpx 36rpx;
}

.follow-btn.followed {
  color: $hm-text-light;
  background: #f2f2f2;
}

.intro {
  margin-top: 24rpx;
  font-size: 26rpx;
  color: $hm-text-sub;
}

.friend-tip {
  margin-top: 16rpx;
  font-size: 22rpx;
  color: $hm-primary;
  background: $hm-primary-light;
  border-radius: 8rpx;
  padding: 10rpx 16rpx;
}

.tabs {
  display: flex;
  background: #fff;
  margin-top: 16rpx;
  border-bottom: 2rpx solid $hm-border;
}

.tab {
  flex: 1;
  display: flex;
  flex-direction: column;
  align-items: center;
  padding: 24rpx 0 16rpx;
  position: relative;
}

.tab-label {
  font-size: 28rpx;
  color: $hm-text-sub;
}

.tab.active .tab-label {
  color: $hm-primary;
  font-weight: 700;
}

.tab-line {
  position: absolute;
  bottom: 0;
  width: 60rpx;
  height: 6rpx;
  border-radius: 3rpx;
  background: $hm-primary;
}

.tab-content {
  padding: 20rpx;
}

.blog-row {
  display: flex;
  background: #fff;
  border-radius: 16rpx;
  overflow: hidden;
  margin-bottom: 20rpx;
  padding: 20rpx;
}

.blog-row-img {
  width: 160rpx;
  height: 120rpx;
  border-radius: 12rpx;
  background: #f0f0f0;
  flex-shrink: 0;
}

.blog-row-ph {
  display: flex;
  align-items: center;
  justify-content: center;
  font-size: 48rpx;
}

.blog-row-body {
  flex: 1;
  margin-left: 20rpx;
  display: flex;
  flex-direction: column;
  justify-content: center;
}

.blog-row-title {
  font-size: 28rpx;
  color: $hm-text-main;
  overflow: hidden;
  white-space: nowrap;
  text-overflow: ellipsis;
}

.blog-row-time {
  margin-top: 12rpx;
  font-size: 22rpx;
  color: $hm-text-light;
}

.empty-line {
  display: block;
  line-height: 1.8;
}
</style>
