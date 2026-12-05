<template>
  <view class="page">
    <NavBar title="笔记详情" />

    <template v-if="blog">
      <view class="author" @click="goAuthorHome">
        <image v-if="blog.icon" class="avatar" :src="toImageUrl(blog.icon)" mode="aspectFill" />
        <view v-else class="avatar avatar-default">👤</view>
        <view class="author-info">
          <text class="author-name">{{ blog.name || '匿名用户' }}</text>
          <text class="time">{{ formatTime(blog.createTime) }}</text>
        </view>
        <view
          v-if="blog.userId && !isMe"
          class="follow-btn"
          :class="{ followed }"
          @click.stop="onFollow"
        >
          {{ followed ? '已关注' : '关注' }}
        </view>
      </view>

      <swiper v-if="images.length" class="banner" indicator-dots circular>
        <swiper-item v-for="(img, index) in images" :key="index">
          <image class="banner-img" :src="img" mode="aspectFill" @click="preview(index)" />
        </swiper-item>
      </swiper>

      <view class="body">
        <text class="title">{{ blog.title }}</text>
        <text class="content">{{ blog.content }}</text>

        <view class="like-row" @click="onLike">
          <text class="like-icon">{{ blog.isLike ? '❤️' : '🤍' }}</text>
          <text>{{ blog.liked ?? 0 }}</text>
        </view>

        <view v-if="shopName" class="shop-link" @click="goShop">
          <text>📍 {{ shopName }}</text>
          <text class="arrow">›</text>
        </view>

        <view class="comments">
          <text class="section-title">评论 {{ blog.comments ?? 0 }}</text>
          <view class="hm-loading">评论功能后端暂未开放</view>
        </view>
      </view>
    </template>

    <view v-else-if="loading" class="hm-loading">加载中...</view>
  </view>
</template>

<script setup lang="ts">
import { computed, ref } from 'vue'
import { onLoad } from '@dcloudio/uni-app'
import NavBar from '@/components/NavBar.vue'
import type { Blog } from '@/types'
import { getBlogById, likeBlog } from '@/api/blog'
import { getShopById } from '@/api/shop'
import { getMe } from '@/api/user'
import { followUser, isFollowed } from '@/api/follow'
import { splitImages, toImageUrl, formatTime } from '@/utils/format'
import { getCachedUser, isLoggedIn, setCachedUser } from '@/utils/auth'

const blog = ref<Blog | null>(null)
const shopName = ref('')
const loading = ref(false)
const myId = ref(0)
const followed = ref(false)

const images = computed(() => splitImages(blog.value?.images).map((path) => toImageUrl(path)))
const isMe = computed(() => !!blog.value?.userId && blog.value.userId === myId.value)

onLoad(async (query) => {
  const id = Number(query?.id)
  if (!id) return
  loading.value = true
  try {
    blog.value = await getBlogById(id)
    if (blog.value?.shopId) {
      const shop = await getShopById(blog.value.shopId)
      shopName.value = shop?.name || ''
    }
    await loadMyId()
    await loadFollowState()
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
  try {
    const me = await getMe()
    myId.value = me.id
    setCachedUser(me)
  } catch (e) {
    // 已统一提示
  }
}

async function loadFollowState() {
  if (!isLoggedIn() || !blog.value?.userId || isMe.value) return
  try {
    followed.value = await isFollowed(blog.value.userId)
  } catch (e) {
    // 已统一提示
  }
}

async function onFollow() {
  if (!isLoggedIn()) {
    uni.showToast({ title: '请先登录', icon: 'none' })
    setTimeout(() => uni.reLaunch({ url: '/pages/login/index' }), 500)
    return
  }
  if (!blog.value?.userId || isMe.value) return
  try {
    const target = !followed.value
    await followUser(blog.value.userId, target)
    followed.value = target
    uni.showToast({ title: target ? '关注成功，TA 回关后即可聊天' : '已取消关注', icon: 'none' })
  } catch (e) {
    // 已统一提示
  }
}

function goAuthorHome() {
  if (!blog.value?.userId) return
  if (isMe.value) {
    uni.switchTab({ url: '/pages/profile/index' })
    return
  }
  uni.navigateTo({ url: `/pages/user/home?id=${blog.value.userId}` })
}

async function onLike() {
  if (!isLoggedIn()) {
    uni.showToast({ title: '请先登录', icon: 'none' })
    setTimeout(() => uni.reLaunch({ url: '/pages/login/index' }), 500)
    return
  }
  if (!blog.value) return
  try {
    await likeBlog(blog.value.id)
    blog.value.isLike = !blog.value.isLike
    blog.value.liked = (blog.value.liked || 0) + (blog.value.isLike ? 1 : -1)
  } catch (e) {
    // 已统一提示
  }
}

function preview(index: number) {
  uni.previewImage({ urls: images.value, current: images.value[index] })
}

function goShop() {
  if (!blog.value?.shopId) return
  uni.navigateTo({ url: `/pages/shop/detail?id=${blog.value.shopId}` })
}
</script>

<style scoped lang="scss">
.page {
  padding-bottom: 60rpx;
}

.author {
  display: flex;
  align-items: center;
  padding: 24rpx;
  background: #fff;
}

.avatar {
  width: 76rpx;
  height: 76rpx;
  border-radius: 50%;
  background: #eee;
}

.avatar-default {
  display: flex;
  align-items: center;
  justify-content: center;
  font-size: 40rpx;
}

.author-info {
  margin-left: 20rpx;
  display: flex;
  flex-direction: column;
}

.author-name {
  font-size: 30rpx;
  font-weight: 600;
}

.time {
  margin-top: 6rpx;
  font-size: 22rpx;
  color: $hm-text-light;
}

.follow-btn {
  margin-left: auto;
  font-size: 26rpx;
  color: #fff;
  background: $hm-primary;
  border-radius: 28rpx;
  padding: 10rpx 32rpx;
}

.follow-btn.followed {
  color: $hm-text-light;
  background: #f2f2f2;
}

.banner {
  width: 100%;
  height: 560rpx;
  background: #f0f0f0;
}

.banner-img {
  width: 100%;
  height: 100%;
}

.body {
  background: #fff;
  margin-top: 16rpx;
  padding: 24rpx;
}

.title {
  font-size: 34rpx;
  font-weight: 700;
  line-height: 1.5;
  display: block;
}

.content {
  display: block;
  margin-top: 20rpx;
  font-size: 28rpx;
  color: $hm-text-sub;
  line-height: 1.8;
  white-space: pre-wrap;
}

.like-row {
  margin-top: 30rpx;
  display: flex;
  align-items: center;
  justify-content: center;
  font-size: 28rpx;
  color: $hm-text-sub;
}

.like-icon {
  margin-right: 10rpx;
  font-size: 40rpx;
}

.shop-link {
  margin-top: 30rpx;
  display: flex;
  align-items: center;
  padding: 20rpx 24rpx;
  background: $hm-primary-light;
  border-radius: 12rpx;
  font-size: 28rpx;
  color: $hm-text-main;
}

.arrow {
  margin-left: auto;
  color: $hm-text-light;
}

.comments {
  margin-top: 40rpx;
}

.section-title {
  font-size: 30rpx;
  font-weight: 600;
  display: block;
  margin-bottom: 16rpx;
}
</style>
