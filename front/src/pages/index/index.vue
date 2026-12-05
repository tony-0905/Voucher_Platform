<template>
  <view class="page">
    <!-- 自定义导航栏 -->
    <view class="navbar" :style="{ paddingTop: statusBarHeight + 'px' }">
      <view class="nav-row">
        <view class="city" @click="onCity">
          <text>杭州</text>
          <text class="city-arrow">▾</text>
        </view>
        <view class="search" @click="goSearch">
          <text class="search-icon">🔍</text>
          <text class="search-ph">请输入商户名、地点</text>
        </view>
        <view class="avatar-wrap" @click="goProfile">
          <image v-if="user?.icon" class="avatar" :src="toImageUrl(user.icon)" mode="aspectFill" />
          <view v-else class="avatar avatar-default">👤</view>
        </view>
      </view>
    </view>

    <!-- 分类九宫格 -->
    <view v-if="types.length" class="cate-grid">
      <view v-for="type in types" :key="type.id" class="cate-item" @click="goType(type)">
        <view class="cate-icon">{{ typeEmoji(type.name) }}</view>
        <text class="cate-name">{{ type.name }}</text>
      </view>
    </view>

    <!-- 笔记瀑布流 -->
    <view class="feed">
      <view v-for="(column, ci) in columns" :key="ci" class="feed-col">
        <view v-for="blog in column" :key="blog.id" class="blog-card" @click="goBlog(blog)">
          <view class="blog-cover" :style="{ height: ci === 0 ? '320rpx' : '260rpx' }">
            <image v-if="cover(blog)" class="blog-img" :src="cover(blog)" mode="aspectFill" />
            <view v-else class="blog-img-placeholder">
              <text class="blog-ph-text">{{ blog.title || '探店笔记' }}</text>
            </view>
          </view>
          <view class="blog-body">
            <text class="blog-title">{{ blog.title }}</text>
            <view class="blog-meta">
              <view class="blog-user" @click.stop="goUser(blog)">
                <image v-if="blog.icon" class="blog-avatar" :src="toImageUrl(blog.icon)" />
                <text class="blog-name">{{ blog.name || '匿名用户' }}</text>
              </view>
              <view class="blog-like" @click.stop="onLike(blog)">
                <text>{{ blog.isLike ? '❤️' : '🤍' }}</text>
                <text class="like-num">{{ blog.liked ?? 0 }}</text>
              </view>
            </view>
          </view>
        </view>
      </view>
    </view>

    <view v-if="!blogs.length && !loading" class="hm-empty">
      <text class="hm-empty-icon">📝</text>
      <text>暂无热门笔记</text>
    </view>
    <view v-if="loading" class="hm-loading">加载中...</view>

    <!-- 悬浮发布按钮 -->
    <view class="fab" @click="goPublish">
      <text class="fab-plus">＋</text>
    </view>
  </view>
</template>

<script setup lang="ts">
import { computed, ref } from 'vue'
import { onLoad, onShow } from '@dcloudio/uni-app'
import type { Blog, ShopType, UserDTO } from '@/types'
import { getHotBlogs, likeBlog } from '@/api/blog'
import { getShopTypes } from '@/api/shop'
import { getMe } from '@/api/user'
import { getCachedUser, isLoggedIn, setCachedUser } from '@/utils/auth'
import { firstImage, toImageUrl } from '@/utils/format'

const statusBarHeight = uni.getSystemInfoSync().statusBarHeight || 0
const types = ref<ShopType[]>([])
const blogs = ref<Blog[]>([])
const loading = ref(false)
const user = ref<UserDTO | null>(getCachedUser())

const columns = computed(() => {
  const left: Blog[] = []
  const right: Blog[] = []
  blogs.value.forEach((blog, index) => {
    ;(index % 2 === 0 ? left : right).push(blog)
  })
  return [left, right]
})

onLoad(() => {
  loadTypes()
  loadBlogs()
})

onShow(() => {
  refreshUser()
})

async function loadTypes() {
  try {
    types.value = await getShopTypes()
  } catch (e) {
    // 已统一提示
  }
}

async function loadBlogs() {
  loading.value = true
  try {
    blogs.value = await getHotBlogs(1)
  } catch (e) {
    // 已统一提示
  } finally {
    loading.value = false
  }
}

async function refreshUser() {
  if (!isLoggedIn()) return
  try {
    const me = await getMe()
    user.value = me
    setCachedUser(me)
  } catch (e) {
    // token 失效时 request 已处理
  }
}

const EMOJI_MAP: Array<{ key: string; emoji: string }> = [
  { key: '美食', emoji: '🍗' },
  { key: 'KTV', emoji: '🎤' },
  { key: '丽人', emoji: '💇' },
  { key: '美睫', emoji: '💅' },
  { key: '按摩', emoji: '💆' },
  { key: '美容', emoji: '✨' },
  { key: '亲子', emoji: '👶' },
  { key: '酒吧', emoji: '🍸' },
  { key: '轰趴', emoji: '🎉' },
  { key: '健身', emoji: '🏋️' },
]

function typeEmoji(name: string) {
  return EMOJI_MAP.find((item) => name.includes(item.key))?.emoji || '🏬'
}

function cover(blog: Blog) {
  return firstImage(blog.images)
}

function onCity() {
  uni.showToast({ title: '定位切换开发中', icon: 'none' })
}

function goSearch() {
  uni.navigateTo({ url: '/pages/shop/search' })
}

function goProfile() {
  uni.switchTab({ url: '/pages/profile/index' })
}

function goType(type: ShopType) {
  uni.navigateTo({
    url: `/pages/shop/list?typeId=${type.id}&name=${encodeURIComponent(type.name)}`,
  })
}

function goBlog(blog: Blog) {
  uni.navigateTo({ url: `/pages/blog/detail?id=${blog.id}` })
}

function goUser(blog: Blog) {
  if (!blog.userId) return
  uni.navigateTo({ url: `/pages/user/home?id=${blog.userId}` })
}

function goPublish() {
  if (!isLoggedIn()) {
    uni.showToast({ title: '请先登录', icon: 'none' })
    setTimeout(() => uni.reLaunch({ url: '/pages/login/index' }), 500)
    return
  }
  uni.navigateTo({ url: '/pages/blog/publish' })
}

async function onLike(blog: Blog) {
  if (!isLoggedIn()) {
    uni.showToast({ title: '请先登录', icon: 'none' })
    setTimeout(() => uni.reLaunch({ url: '/pages/login/index' }), 500)
    return
  }
  try {
    await likeBlog(blog.id)
    blog.isLike = !blog.isLike
    blog.liked = (blog.liked || 0) + (blog.isLike ? 1 : -1)
  } catch (e) {
    // 已统一提示
  }
}
</script>

<style scoped lang="scss">
.page {
  padding-bottom: 140rpx;
}

.navbar {
  background: $hm-primary;
  position: sticky;
  top: 0;
  z-index: 50;
}

.nav-row {
  height: 88rpx;
  display: flex;
  align-items: center;
  padding: 0 24rpx;
}

.city {
  display: flex;
  align-items: center;
  color: #fff;
  font-size: 28rpx;
  margin-right: 20rpx;
  flex-shrink: 0;
}

.city-arrow {
  font-size: 22rpx;
  margin-left: 6rpx;
}

.search {
  flex: 1;
  height: 60rpx;
  background: #fff;
  border-radius: 30rpx;
  display: flex;
  align-items: center;
  padding: 0 20rpx;
}

.search-icon {
  font-size: 24rpx;
  margin-right: 10rpx;
}

.search-ph {
  color: #bbbbbb;
  font-size: 26rpx;
}

.avatar-wrap {
  margin-left: 20rpx;
  flex-shrink: 0;
}

.avatar {
  width: 60rpx;
  height: 60rpx;
  border-radius: 50%;
  background: #fff;
}

.avatar-default {
  display: flex;
  align-items: center;
  justify-content: center;
  font-size: 32rpx;
}

.cate-grid {
  display: flex;
  flex-wrap: wrap;
  background: #fff;
  padding: 20rpx 0;
  margin-bottom: 16rpx;
}

.cate-item {
  width: 20%;
  display: flex;
  flex-direction: column;
  align-items: center;
  padding: 14rpx 0;
}

.cate-icon {
  width: 88rpx;
  height: 88rpx;
  border-radius: 24rpx;
  background: #fff4ef;
  display: flex;
  align-items: center;
  justify-content: center;
  font-size: 44rpx;
}

.cate-name {
  margin-top: 10rpx;
  font-size: 24rpx;
  color: $hm-text-sub;
}

.feed {
  display: flex;
  padding: 0 12rpx;
}

.feed-col {
  flex: 1;
  padding: 0 8rpx;
}

.blog-card {
  background: #fff;
  border-radius: 16rpx;
  overflow: hidden;
  margin-bottom: 20rpx;
}

.blog-cover {
  width: 100%;
  background: #ffe9df;
}

.blog-img {
  width: 100%;
  height: 100%;
}

.blog-img-placeholder {
  width: 100%;
  height: 100%;
  display: flex;
  align-items: center;
  justify-content: center;
  padding: 20rpx;
  box-sizing: border-box;
  background: linear-gradient(135deg, #ffe9df, #ffd9c8);
}

.blog-ph-text {
  font-size: 26rpx;
  color: #b96b47;
  text-align: center;
  line-height: 1.6;
}

.blog-body {
  padding: 16rpx;
}

.blog-title {
  font-size: 28rpx;
  color: $hm-text-main;
  line-height: 1.5;
  display: -webkit-box;
  -webkit-box-orient: vertical;
  -webkit-line-clamp: 2;
  overflow: hidden;
}

.blog-meta {
  display: flex;
  align-items: center;
  margin-top: 16rpx;
}

.blog-user {
  display: flex;
  align-items: center;
  flex: 1;
  overflow: hidden;
}

.blog-avatar {
  width: 40rpx;
  height: 40rpx;
  border-radius: 50%;
  background: #eee;
  flex-shrink: 0;
}

.blog-name {
  margin-left: 10rpx;
  font-size: 24rpx;
  color: $hm-text-light;
  overflow: hidden;
  white-space: nowrap;
  text-overflow: ellipsis;
}

.blog-like {
  display: flex;
  align-items: center;
  flex-shrink: 0;
  font-size: 26rpx;
}

.like-num {
  margin-left: 6rpx;
  font-size: 24rpx;
  color: $hm-text-sub;
}

.fab {
  position: fixed;
  left: 50%;
  transform: translateX(-50%);
  bottom: 40rpx;
  width: 110rpx;
  height: 110rpx;
  border-radius: 50%;
  background: linear-gradient(135deg, #ff8a50, $hm-primary);
  display: flex;
  align-items: center;
  justify-content: center;
  box-shadow: 0 8rpx 24rpx rgba(255, 102, 51, 0.4);
  z-index: 999;
}

.fab-plus {
  color: #fff;
  font-size: 64rpx;
  line-height: 1;
  margin-top: -6rpx;
}
</style>
