<template>
  <view class="page">
    <NavBar title="商户详情" />

    <template v-if="shop">
      <swiper v-if="images.length" class="banner" indicator-dots circular>
        <swiper-item v-for="(img, index) in images" :key="index">
          <image class="banner-img" :src="img" mode="aspectFill" />
        </swiper-item>
      </swiper>
      <view v-else class="banner banner-placeholder">
        <text>暂无图片</text>
      </view>

      <view class="card section">
        <view class="name-row">
          <text class="name">{{ shop.name }}</text>
          <text v-if="shop.distance !== undefined" class="distance">
            {{ formatDistance(shop.distance) }}
          </text>
        </view>
        <view class="score-row">
          <text v-for="(on, index) in stars" :key="index" class="star" :class="{ on }">★</text>
          <text class="score-num">{{ formatScore(shop.score) }}</text>
          <text v-if="shop.comments" class="comments">{{ shop.comments }}条评价</text>
        </view>
        <text class="line">人均 ¥{{ shop.avgPrice ?? '-' }}</text>
        <text class="line">📍{{ shop.address || '暂无地址' }}</text>
        <text v-if="shop.openHours" class="line">🕘 营业时间：{{ shop.openHours }}</text>
      </view>

      <view class="card section">
        <text class="section-title">优惠券</text>
        <view v-for="voucher in vouchers" :key="voucher.id" class="voucher">
          <view class="voucher-left">
            <text class="voucher-title">{{ voucher.title }}</text>
            <text class="voucher-sub">{{ voucher.subTitle }}</text>
            <text class="voucher-stock">剩余 {{ voucher.stock ?? '-' }} 张</text>
          </view>
          <view class="voucher-right">
            <view class="price-row">
              <text class="voucher-price">¥{{ ((voucher.payValue || 0) / 100).toFixed(0) }}</text>
              <text class="voucher-origin">¥{{ ((voucher.actualValue || 0) / 100).toFixed(0) }}</text>
            </view>
            <button class="buy-btn" @click="onSeckill(voucher)">抢购</button>
          </view>
        </view>
        <view v-if="!vouchers.length" class="hm-loading">暂无优惠券</view>
      </view>

      <view class="card section">
        <text class="section-title">探店笔记</text>
        <button class="note-btn" @click="goPublish">去发笔记</button>
      </view>
    </template>

    <view v-else-if="loading" class="hm-loading">加载中...</view>
  </view>
</template>

<script setup lang="ts">
import { computed, ref } from 'vue'
import { onLoad } from '@dcloudio/uni-app'
import NavBar from '@/components/NavBar.vue'
import type { Shop, Voucher } from '@/types'
import { getShopById } from '@/api/shop'
import { getVouchersOfShop, seckillVoucher } from '@/api/voucher'
import { splitImages, toImageUrl, formatDistance, formatScore } from '@/utils/format'
import { isLoggedIn } from '@/utils/auth'

const shop = ref<Shop | null>(null)
const vouchers = ref<Voucher[]>([])
const loading = ref(false)

const images = computed(() => splitImages(shop.value?.images).map((path) => toImageUrl(path)))
const stars = computed(() => {
  const score = (shop.value?.score || 0) / 10
  return [1, 2, 3, 4, 5].map((i) => i <= Math.round(score))
})

onLoad(async (query) => {
  const id = Number(query?.id)
  if (!id) return
  loading.value = true
  try {
    shop.value = await getShopById(id)
    vouchers.value = await getVouchersOfShop(id)
  } catch (e) {
    // 已统一提示
  } finally {
    loading.value = false
  }
})

async function onSeckill(voucher: Voucher) {
  if (!isLoggedIn()) {
    uni.showToast({ title: '请先登录', icon: 'none' })
    setTimeout(() => uni.reLaunch({ url: '/pages/login/index' }), 500)
    return
  }
  const confirmed = await new Promise<boolean>((resolve) => {
    uni.showModal({
      title: '确认抢购',
      content: `${voucher.title}，实付 ¥${((voucher.payValue || 0) / 100).toFixed(2)}`,
      success: (res) => resolve(res.confirm),
      fail: () => resolve(false),
    })
  })
  if (!confirmed) return
  try {
    await seckillVoucher(voucher.id)
    uni.showToast({ title: '抢购成功，订单处理中', icon: 'none' })
  } catch (e) {
    // 已统一提示（库存不足 / 不能重复下单）
  }
}

function goPublish() {
  if (!isLoggedIn()) {
    uni.showToast({ title: '请先登录', icon: 'none' })
    return
  }
  const name = encodeURIComponent(shop.value?.name || '')
  uni.navigateTo({ url: `/pages/blog/publish?shopId=${shop.value?.id}&shopName=${name}` })
}
</script>

<style scoped lang="scss">
.page {
  padding-bottom: 40rpx;
}

.banner {
  width: 100%;
  height: 420rpx;
  background: #ffe9df;
}

.banner-placeholder {
  display: flex;
  align-items: center;
  justify-content: center;
  color: #b96b47;
}

.banner-img {
  width: 100%;
  height: 100%;
}

.section {
  margin: 20rpx;
  padding: 24rpx;
}

.name-row {
  display: flex;
  align-items: center;
}

.name {
  font-size: 36rpx;
  font-weight: 700;
  flex: 1;
}

.distance {
  font-size: 24rpx;
  color: $hm-text-light;
}

.score-row {
  display: flex;
  align-items: center;
  margin-top: 12rpx;
}

.star {
  font-size: 28rpx;
  color: #dddddd;
  margin-right: 4rpx;
}

.star.on {
  color: #ffb800;
}

.score-num {
  margin-left: 12rpx;
  color: $hm-primary;
  font-weight: 600;
  font-size: 30rpx;
}

.comments {
  margin-left: auto;
  font-size: 24rpx;
  color: $hm-text-light;
}

.line {
  display: block;
  margin-top: 12rpx;
  font-size: 26rpx;
  color: $hm-text-sub;
}

.section-title {
  font-size: 30rpx;
  font-weight: 600;
  display: block;
  margin-bottom: 20rpx;
}

.voucher {
  display: flex;
  background: $hm-primary-light;
  border-radius: 12rpx;
  padding: 20rpx;
  margin-bottom: 16rpx;
}

.voucher-left {
  flex: 1;
  display: flex;
  flex-direction: column;
}

.voucher-title {
  font-size: 30rpx;
  font-weight: 600;
  color: $hm-text-main;
}

.voucher-sub {
  font-size: 24rpx;
  color: $hm-text-sub;
  margin-top: 8rpx;
}

.voucher-stock {
  font-size: 22rpx;
  color: $hm-text-light;
  margin-top: 8rpx;
}

.voucher-right {
  display: flex;
  flex-direction: column;
  align-items: flex-end;
  justify-content: center;
}

.price-row {
  display: flex;
  align-items: baseline;
}

.voucher-price {
  color: $hm-primary;
  font-size: 36rpx;
  font-weight: 700;
}

.voucher-origin {
  margin-left: 10rpx;
  font-size: 22rpx;
  color: $hm-text-light;
  text-decoration: line-through;
}

.buy-btn {
  margin-top: 12rpx;
  height: 56rpx;
  line-height: 56rpx;
  padding: 0 28rpx;
  font-size: 26rpx;
  color: #fff;
  background: $hm-primary;
  border-radius: 28rpx;
}

.note-btn {
  height: 76rpx;
  line-height: 76rpx;
  font-size: 28rpx;
  color: $hm-primary;
  background: $hm-primary-light;
  border-radius: 38rpx;
}
</style>
