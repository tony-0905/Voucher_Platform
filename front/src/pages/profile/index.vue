<template>
  <view class="page">
    <NavBar title="个人主页" />

    <view v-if="!logged" class="hm-empty">
      <text class="hm-empty-icon">🙈</text>
      <text>登录后查看个人主页</text>
      <button class="goto-login" @click="goLogin">去登录</button>
    </view>

    <template v-else>
      <view class="header">
        <view class="header-top">
          <image v-if="user?.icon" class="avatar" :src="toImageUrl(user.icon)" mode="aspectFill" />
          <view v-else class="avatar avatar-default">👤</view>
          <view class="header-info">
            <text class="nick">{{ user?.nickName || '加载中...' }}</text>
            <text v-if="info?.city" class="city-tag">{{ info.city }}</text>
          </view>
          <view class="logout" @click="onLogout">退出登录</view>
        </view>
        <view class="edit-btn" @click="goEdit">编辑资料</view>
        <view class="intro">
          <text class="intro-text">{{ info?.introduce || '添加个人简介，让大家更好的认识你' }}</text>
          <text class="intro-icon">✎</text>
        </view>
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
        <view v-for="blog in myBlogs" :key="blog.id" class="blog-row" @click="goBlog(blog)">
          <image v-if="cover(blog)" class="blog-row-img" :src="cover(blog)" mode="aspectFill" />
          <view v-else class="blog-row-img blog-row-ph">📝</view>
          <view class="blog-row-body">
            <text class="blog-row-title">{{ blog.title || '无标题笔记' }}</text>
            <text class="blog-row-time">{{ formatTime(blog.createTime) }}</text>
          </view>
        </view>
        <view v-if="!myBlogs.length" class="hm-empty">
          <text class="hm-empty-icon">📝</text>
          <text>还没有发布笔记</text>
        </view>
      </view>

      <view v-else class="hm-empty">
        <text class="hm-empty-icon">{{ activeTab === 'reviews' ? '💬' : '👥' }}</text>
        <text class="empty-line">{{ emptyText }}</text>
      </view>
    </template>
  </view>
</template>

<script setup lang="ts">
import { computed, ref } from 'vue'
import { onShow } from '@dcloudio/uni-app'
import NavBar from '@/components/NavBar.vue'
import type { Blog, UserDTO, UserInfo } from '@/types'
import { getMe, getUserInfo, logout } from '@/api/user'
import { getMyBlogs } from '@/api/blog'
import { clearAuth, isLoggedIn } from '@/utils/auth'
import { disconnectChat } from '@/utils/stomp'
import { firstImage, formatTime, toImageUrl } from '@/utils/format'

type TabKey = 'blogs' | 'reviews' | 'fans' | 'follows'

const logged = ref(false)
const user = ref<UserDTO | null>(null)
const info = ref<UserInfo | null>(null)
const myBlogs = ref<Blog[]>([])
const activeTab = ref<TabKey>('blogs')

const tabs = computed(() => [
  { key: 'blogs' as TabKey, label: '笔记' },
  { key: 'reviews' as TabKey, label: '评价' },
  { key: 'fans' as TabKey, label: `粉丝(${info.value?.fans ?? 0})` },
  { key: 'follows' as TabKey, label: `关注(${info.value?.followee ?? 0})` },
])

const emptyText = computed(() => {
  if (activeTab.value === 'reviews') return '评价功能暂未开放'
  if (activeTab.value === 'fans') return `粉丝列表接口暂未开放，当前粉丝 ${info.value?.fans ?? 0} 位`
  return `关注列表接口暂未开放，当前关注 ${info.value?.followee ?? 0} 位`
})

onShow(() => {
  logged.value = isLoggedIn()
  if (logged.value) {
    loadProfile()
  }
})

async function loadProfile() {
  try {
    user.value = await getMe()
    info.value = (await getUserInfo(user.value.id)) || null
    myBlogs.value = await getMyBlogs(1)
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

function goEdit() {
  uni.navigateTo({ url: '/pages/profile/edit' })
}

function goLogin() {
  uni.reLaunch({ url: '/pages/login/index' })
}

async function onLogout() {
  const confirmed = await new Promise<boolean>((resolve) => {
    uni.showModal({
      title: '提示',
      content: '确定要退出登录吗？',
      success: (res) => resolve(res.confirm),
      fail: () => resolve(false),
    })
  })
  if (!confirmed) return
  try {
    await logout()
  } catch (e) {
    // 后端退出接口不可靠，忽略错误
  }
  disconnectChat()
  clearAuth()
  uni.reLaunch({ url: '/pages/login/index' })
}
</script>

<style scoped lang="scss">
.page {
  padding-bottom: 60rpx;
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

.logout {
  font-size: 26rpx;
  color: #fff;
  background: $hm-primary;
  border-radius: 8rpx;
  padding: 12rpx 24rpx;
}

.edit-btn {
  margin-top: 20rpx;
  align-self: flex-start;
  display: inline-block;
  font-size: 26rpx;
  color: $hm-text-sub;
  border: 2rpx solid #dddddd;
  border-radius: 30rpx;
  padding: 8rpx 40rpx;
}

.intro {
  margin-top: 24rpx;
  display: flex;
  align-items: center;
  font-size: 26rpx;
  color: $hm-text-sub;
}

.intro-text {
  flex: 1;
}

.intro-icon {
  color: $hm-primary;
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
