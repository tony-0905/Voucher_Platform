<template>
  <view class="shop-card" @click="emit('click')">
    <image class="shop-img" :src="cover" mode="aspectFill" />
    <view class="shop-info">
      <text class="shop-name">{{ shop.name }}</text>
      <view class="shop-score">
        <text v-for="(on, index) in stars" :key="index" class="star" :class="{ on }">★</text>
        <text class="score-num">{{ formatScore(shop.score) }}</text>
        <text v-if="shop.comments" class="shop-comments">{{ formatCount(shop.comments) }}条</text>
      </view>
      <view class="shop-line">
        <text v-if="shop.area" class="shop-area">{{ shop.area }}</text>
        <text v-if="shop.distance !== undefined" class="shop-distance">
          {{ formatDistance(shop.distance) }}
        </text>
      </view>
      <text class="shop-price">¥{{ shop.avgPrice ?? '-' }}/人</text>
      <text class="shop-address">📍{{ shop.address || shop.area || '暂无地址' }}</text>
    </view>
  </view>
</template>

<script setup lang="ts">
import { computed } from 'vue'
import type { Shop } from '@/types'
import { firstImage, formatCount, formatDistance, formatScore } from '@/utils/format'

const props = defineProps<{ shop: Shop }>()
const emit = defineEmits<{ (e: 'click'): void }>()

const cover = computed(() => firstImage(props.shop.images))

const stars = computed(() => {
  const score = (props.shop.score || 0) / 10
  return [1, 2, 3, 4, 5].map((i) => i <= Math.round(score))
})
</script>

<style scoped lang="scss">
.shop-card {
  display: flex;
  background: #fff;
  padding: 24rpx;
  margin: 0 20rpx 20rpx;
  border-radius: 16rpx;
}

.shop-img {
  width: 180rpx;
  height: 180rpx;
  border-radius: 12rpx;
  background: #f0f0f0;
  flex-shrink: 0;
}

.shop-info {
  flex: 1;
  margin-left: 20rpx;
  overflow: hidden;
  display: flex;
  flex-direction: column;
}

.shop-name {
  font-size: 30rpx;
  font-weight: 600;
  color: $hm-text-main;
  overflow: hidden;
  white-space: nowrap;
  text-overflow: ellipsis;
}

.shop-score {
  display: flex;
  align-items: center;
  margin-top: 8rpx;
}

.star {
  font-size: 24rpx;
  color: #dddddd;
  margin-right: 2rpx;
}

.star.on {
  color: #ffb800;
}

.score-num {
  font-size: 26rpx;
  color: $hm-primary;
  font-weight: 600;
  margin-left: 8rpx;
}

.shop-comments {
  font-size: 24rpx;
  color: $hm-text-light;
  margin-left: auto;
}

.shop-line {
  display: flex;
  align-items: center;
  margin-top: 8rpx;
  font-size: 24rpx;
  color: $hm-text-sub;
}

.shop-distance {
  margin-left: auto;
  color: $hm-text-light;
}

.shop-price {
  margin-top: 8rpx;
  font-size: 26rpx;
  color: $hm-text-main;
}

.shop-address {
  margin-top: 8rpx;
  font-size: 24rpx;
  color: $hm-text-light;
  overflow: hidden;
  white-space: nowrap;
  text-overflow: ellipsis;
}
</style>
