<template>
  <view class="page">
    <view class="nav" :style="{ paddingTop: statusBarHeight + 'px' }">
      <view class="nav-inner">
        <text class="nav-cancel" @click="goBack">取消</text>
        <text class="nav-title">发笔记</text>
        <view class="nav-publish" :class="{ disabled: submitting }" @click="onPublish">发布</view>
      </view>
    </view>
    <view class="nav-fill" :style="{ height: navHeight + 'px' }" />

    <view class="section">
      <view class="photo-grid">
        <view v-for="(img, index) in images" :key="img" class="photo-item">
          <image class="photo" :src="toImageUrl(img)" mode="aspectFill" @click="preview(index)" />
          <view class="photo-del" @click.stop="removeImage(index)">×</view>
        </view>
        <view v-if="images.length < 9" class="photo-add" @click="chooseImage">
          <text class="photo-add-icon">📷</text>
          <text class="photo-add-text">上传照片</text>
        </view>
      </view>

      <input
        v-model="title"
        class="title-input"
        maxlength="40"
        placeholder="填写标题更容易上首页哦~"
        placeholder-class="ph"
      />
      <textarea
        v-model="content"
        class="content-input"
        maxlength="1000"
        placeholder="最近打卡了什么地方，有什么新奇体验呢？"
        placeholder-class="ph"
      />
    </view>

    <view class="section shop-row" @click="chooseShop">
      <text class="shop-label">关联商户</text>
      <view class="shop-value">
        <text v-if="shopName" class="shop-name">{{ shopName }}</text>
        <text v-else class="shop-placeholder">去选择</text>
        <text class="arrow">›</text>
      </view>
    </view>
  </view>
</template>

<script setup lang="ts">
import { ref } from 'vue'
import { onLoad, onUnload } from '@dcloudio/uni-app'
import { uploadBlogImage } from '@/api/upload'
import { publishBlog } from '@/api/blog'
import { toImageUrl } from '@/utils/format'

const statusBarHeight = uni.getSystemInfoSync().statusBarHeight || 0
const navHeight = statusBarHeight + 44

const images = ref<string[]>([])
const title = ref('')
const content = ref('')
const shopId = ref<number | null>(null)
const shopName = ref('')
const submitting = ref(false)
const uploading = ref(false)

onLoad((query) => {
  if (query?.shopId) {
    shopId.value = Number(query.shopId)
    shopName.value = decodeURIComponent((query.shopName as string) || '')
  }
  uni.$on('hmdp:selectShop', onSelectShop)
})

onUnload(() => {
  uni.$off('hmdp:selectShop', onSelectShop)
})

function onSelectShop(data: { id: number; name: string }) {
  shopId.value = data.id
  shopName.value = data.name
}

async function chooseImage() {
  if (uploading.value) return
  const res = await new Promise<{ tempFilePaths: string[] }>((resolve, reject) => {
    uni.chooseImage({
      count: 9 - images.value.length,
      success: (r) => resolve(r as unknown as { tempFilePaths: string[] }),
      fail: reject,
    })
  }).catch(() => null)
  if (!res?.tempFilePaths?.length) return

  uploading.value = true
  uni.showLoading({ title: '上传中...', mask: true })
  try {
    for (const path of res.tempFilePaths) {
      const url = await uploadBlogImage(path)
      images.value.push(url)
    }
  } catch (e) {
    // 已统一提示
  } finally {
    uploading.value = false
    uni.hideLoading()
  }
}

function removeImage(index: number) {
  images.value.splice(index, 1)
}

function preview(index: number) {
  uni.previewImage({
    urls: images.value.map((path) => toImageUrl(path)),
    current: toImageUrl(images.value[index]),
  })
}

function chooseShop() {
  uni.navigateTo({ url: '/pages/shop/search?mode=select' })
}

function goBack() {
  uni.navigateBack()
}

async function onPublish() {
  if (submitting.value || uploading.value) return
  if (!images.value.length && !content.value.trim()) {
    uni.showToast({ title: '写点内容或上传照片吧', icon: 'none' })
    return
  }
  if (!shopId.value) {
    uni.showToast({ title: '请选择关联商户', icon: 'none' })
    return
  }
  submitting.value = true
  try {
    await publishBlog({
      shopId: shopId.value,
      title: title.value.trim(),
      images: images.value.join(','),
      content: content.value.trim(),
    })
    uni.showToast({ title: '发布成功', icon: 'success' })
    setTimeout(() => uni.navigateBack(), 600)
  } catch (e) {
    // 已统一提示
  } finally {
    submitting.value = false
  }
}
</script>

<style scoped lang="scss">
.page {
  min-height: 100vh;
  background: #fff;
}

.nav {
  position: fixed;
  top: 0;
  left: 0;
  right: 0;
  z-index: 100;
  background: #fff;
  border-bottom: 2rpx solid $hm-primary;
}

.nav-inner {
  height: 44px;
  display: flex;
  align-items: center;
  padding: 0 24rpx;
}

.nav-cancel {
  font-size: 30rpx;
  color: $hm-text-main;
  width: 140rpx;
}

.nav-title {
  flex: 1;
  text-align: center;
  font-size: 34rpx;
  font-weight: 600;
}

.nav-publish {
  width: 140rpx;
  height: 56rpx;
  line-height: 56rpx;
  text-align: center;
  font-size: 26rpx;
  color: #fff;
  background: $hm-primary;
  border-radius: 28rpx;
}

.nav-publish.disabled {
  opacity: 0.6;
}

.section {
  padding: 24rpx;
}

.photo-grid {
  display: flex;
  flex-wrap: wrap;
}

.photo-item {
  position: relative;
  width: 200rpx;
  height: 200rpx;
  margin: 0 16rpx 16rpx 0;
}

.photo {
  width: 100%;
  height: 100%;
  border-radius: 12rpx;
  background: #f0f0f0;
}

.photo-del {
  position: absolute;
  top: -14rpx;
  right: -14rpx;
  width: 40rpx;
  height: 40rpx;
  border-radius: 50%;
  background: rgba(0, 0, 0, 0.6);
  color: #fff;
  font-size: 30rpx;
  display: flex;
  align-items: center;
  justify-content: center;
}

.photo-add {
  width: 200rpx;
  height: 200rpx;
  border: 2rpx dashed #cccccc;
  border-radius: 12rpx;
  display: flex;
  flex-direction: column;
  align-items: center;
  justify-content: center;
  color: $hm-text-light;
}

.photo-add-icon {
  font-size: 52rpx;
}

.photo-add-text {
  margin-top: 10rpx;
  font-size: 24rpx;
}

.title-input {
  margin-top: 20rpx;
  height: 88rpx;
  font-size: 32rpx;
  border-bottom: 2rpx solid $hm-border;
}

.content-input {
  margin-top: 20rpx;
  width: 100%;
  min-height: 260rpx;
  font-size: 28rpx;
  line-height: 1.8;
}

.ph {
  color: #bbbbbb;
}

.shop-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  border-top: 16rpx solid $hm-bg;
}

.shop-label {
  font-size: 30rpx;
  font-weight: 600;
}

.shop-value {
  display: flex;
  align-items: center;
  font-size: 28rpx;
  color: $hm-text-light;
}

.shop-name {
  color: $hm-text-main;
  max-width: 420rpx;
  overflow: hidden;
  white-space: nowrap;
  text-overflow: ellipsis;
}

.arrow {
  margin-left: 10rpx;
}
</style>
