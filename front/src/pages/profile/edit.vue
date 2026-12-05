<template>
  <view class="page">
    <view class="group">
      <view class="row" @click="onTap('头像')">
        <text class="label">头像</text>
        <view class="value">
          <image v-if="user?.icon" class="avatar" :src="toImageUrl(user.icon)" mode="aspectFill" />
          <text v-else class="placeholder">未设置</text>
          <text class="arrow">›</text>
        </view>
      </view>
      <view class="row" @click="onTap('昵称')">
        <text class="label">昵称</text>
        <view class="value">
          <text>{{ user?.nickName || '未设置' }}</text>
          <text class="arrow">›</text>
        </view>
      </view>
      <view class="row" @click="onTap('个人介绍')">
        <text class="label">个人介绍</text>
        <view class="value">
          <text>{{ info?.introduce || '介绍一下自己' }}</text>
          <text class="arrow">›</text>
        </view>
      </view>
    </view>

    <view class="group">
      <view class="row" @click="onTap('性别')">
        <text class="label">性别</text>
        <view class="value">
          <text>{{ genderText }}</text>
          <text class="arrow">›</text>
        </view>
      </view>
      <view class="row" @click="onTap('城市')">
        <text class="label">城市</text>
        <view class="value">
          <text>{{ info?.city || '选择' }}</text>
          <text class="arrow">›</text>
        </view>
      </view>
      <view class="row" @click="onTap('生日')">
        <text class="label">生日</text>
        <view class="value">
          <text>{{ info?.birthday || '添加' }}</text>
          <text class="arrow">›</text>
        </view>
      </view>
    </view>

    <view class="group">
      <view class="row" @click="onTap('我的积分')">
        <text class="label">我的积分</text>
        <view class="value">
          <text>{{ info?.credits ?? 0 }}</text>
          <text class="arrow">›</text>
        </view>
      </view>
      <view class="row" @click="onTap('会员等级')">
        <text class="label">会员等级</text>
        <view class="value">
          <text :class="{ vip: info?.level }">{{ info?.level ? 'VIP 会员' : '成为VIP尊享特权' }}</text>
          <text class="arrow">›</text>
        </view>
      </view>
    </view>

    <view class="tip">编辑功能待后端开放接口后接入</view>
  </view>
</template>

<script setup lang="ts">
import { computed, ref } from 'vue'
import { onLoad } from '@dcloudio/uni-app'
import type { UserDTO, UserInfo } from '@/types'
import { getMe, getUserInfo } from '@/api/user'
import { toImageUrl } from '@/utils/format'

const user = ref<UserDTO | null>(null)
const info = ref<UserInfo | null>(null)

const genderText = computed(() => {
  if (info.value?.gender === undefined || info.value?.gender === null) return '选择'
  return info.value.gender ? '女' : '男'
})

onLoad(async () => {
  try {
    user.value = await getMe()
    info.value = (await getUserInfo(user.value.id)) || null
  } catch (e) {
    // 已统一提示
  }
})

function onTap(label: string) {
  uni.showToast({ title: `${label}编辑接口暂未开放`, icon: 'none' })
}
</script>

<style scoped lang="scss">
.page {
  padding-bottom: 40rpx;
}

.group {
  background: #fff;
  margin-top: 20rpx;
}

.row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: 28rpx 24rpx;
  border-bottom: 2rpx solid $hm-border;
}

.row:last-child {
  border-bottom: none;
}

.label {
  font-size: 30rpx;
  color: $hm-text-main;
}

.value {
  display: flex;
  align-items: center;
  font-size: 28rpx;
  color: $hm-text-sub;
}

.avatar {
  width: 80rpx;
  height: 80rpx;
  border-radius: 50%;
  background: #f0f0f0;
}

.arrow {
  margin-left: 12rpx;
  color: #cccccc;
}

.vip {
  color: #4a6edb;
}

.tip {
  margin-top: 40rpx;
  text-align: center;
  font-size: 24rpx;
  color: $hm-text-light;
}
</style>
