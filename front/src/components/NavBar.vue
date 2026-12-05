<template>
  <view>
    <view class="nav" :style="{ paddingTop: statusBarHeight + 'px' }">
      <view class="nav-inner">
        <view class="nav-side nav-left" @click="onBack">
          <slot name="left">
            <text v-if="showBack" class="nav-back">‹</text>
          </slot>
        </view>
        <text class="nav-title">{{ title }}</text>
        <view class="nav-side nav-right">
          <slot name="right" />
        </view>
      </view>
    </view>
    <view class="nav-fill" :style="{ height: navHeight + 'px' }" />
  </view>
</template>

<script setup lang="ts">
import { computed } from 'vue'

const props = withDefaults(defineProps<{ title?: string; showBack?: boolean }>(), {
  title: '',
  showBack: true,
})

const statusBarHeight = uni.getSystemInfoSync().statusBarHeight || 0
const navHeight = computed(() => statusBarHeight + 44)

function onBack() {
  if (!props.showBack) return
  uni.navigateBack({
    fail: () => {
      uni.switchTab({ url: '/pages/index/index' })
    },
  })
}
</script>

<style scoped lang="scss">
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
  padding: 0 20rpx;
}

.nav-side {
  width: 160rpx;
  display: flex;
  align-items: center;
}

.nav-left {
  justify-content: flex-start;
}

.nav-right {
  justify-content: flex-end;
}

.nav-back {
  font-size: 60rpx;
  line-height: 1;
  color: $hm-primary;
  padding-right: 20rpx;
}

.nav-title {
  flex: 1;
  text-align: center;
  font-size: 34rpx;
  font-weight: 600;
  color: $hm-text-main;
  overflow: hidden;
  white-space: nowrap;
  text-overflow: ellipsis;
}
</style>
