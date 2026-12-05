<template>
  <view class="page">
    <NavBar title="地图" />
    <view class="hm-empty">
      <text class="hm-empty-icon">🗺️</text>
      <text class="line">附近商户地图</text>
      <text class="line sub">定位 + 地图 SDK 接入后开放</text>
    </view>
  </view>
</template>

<script setup lang="ts">
import NavBar from '@/components/NavBar.vue'
</script>

<style scoped lang="scss">
.line {
  display: block;
}

.sub {
  font-size: 24rpx;
  color: #cccccc;
  margin-top: 12rpx;
}
</style>
