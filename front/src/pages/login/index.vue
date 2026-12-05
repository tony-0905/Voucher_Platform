<template>
  <view class="page">
    <view class="form">
      <view class="row">
        <input
          v-model="phone"
          class="input phone-input"
          type="number"
          maxlength="11"
          placeholder="请输入手机号"
          placeholder-class="ph"
        />
        <button class="code-btn" :disabled="counting" @click="onSendCode">
          {{ counting ? `${seconds}s后重发` : '发送验证码' }}
        </button>
      </view>
      <view class="row">
        <input
          v-model="code"
          class="input"
          type="number"
          maxlength="6"
          placeholder="请输入验证码"
          placeholder-class="ph"
        />
      </view>
      <view class="tips">未注册的手机号码验证后自动创建账户</view>
      <button class="login-btn" @click="onLogin">登 录</button>
      <view class="password-link" @click="onPasswordLogin">密码登录</view>
    </view>

    <view class="agreement">
      <view class="cb" :class="{ on: agreed }" @click="agreed = !agreed">
        <text v-if="agreed" class="cb-icon">✓</text>
      </view>
      <text class="agreement-text" @click="agreed = !agreed">
        我已阅读并同意《黑马点评用户服务协议》、《隐私政策》等，接受免除或者限制责任、诉讼管辖约定等粗体标示条款
      </text>
    </view>
  </view>
</template>

<script setup lang="ts">
import { ref } from 'vue'
import { onLoad, onUnload } from '@dcloudio/uni-app'
import { login, sendCode } from '@/api/user'
import { isLoggedIn, setToken } from '@/utils/auth'

const phone = ref('')
const code = ref('')
const agreed = ref(false)
const counting = ref(false)
const seconds = ref(60)
let timer: ReturnType<typeof setInterval> | null = null

onLoad(() => {
  if (isLoggedIn()) {
    uni.switchTab({ url: '/pages/index/index' })
  }
})

onUnload(() => {
  if (timer) clearInterval(timer)
})

function validPhone() {
  if (!/^1[3-9]\d{9}$/.test(phone.value)) {
    uni.showToast({ title: '请输入正确的手机号', icon: 'none' })
    return false
  }
  return true
}

async function onSendCode() {
  if (counting.value || !validPhone()) return
  try {
    await sendCode(phone.value)
    uni.showToast({ title: '验证码已发送', icon: 'none' })
    counting.value = true
    seconds.value = 60
    timer = setInterval(() => {
      seconds.value -= 1
      if (seconds.value <= 0) {
        counting.value = false
        if (timer) clearInterval(timer)
      }
    }, 1000)
  } catch (e) {
    // 错误提示已在 request 中处理
  }
}

async function onLogin() {
  if (!validPhone()) return
  if (!code.value) {
    uni.showToast({ title: '请输入验证码', icon: 'none' })
    return
  }
  if (!agreed.value) {
    uni.showToast({ title: '请先阅读并同意用户协议', icon: 'none' })
    return
  }
  try {
    const token = await login(phone.value, code.value)
    setToken(token)
    uni.showToast({ title: '登录成功', icon: 'none' })
    setTimeout(() => {
      uni.switchTab({ url: '/pages/index/index' })
    }, 400)
  } catch (e) {
    // 错误提示已在 request 中处理
  }
}

function onPasswordLogin() {
  uni.showToast({ title: '密码登录暂未开放', icon: 'none' })
}
</script>

<style scoped lang="scss">
.page {
  min-height: 100vh;
  background: #fff;
  display: flex;
  flex-direction: column;
}

.form {
  padding: 40rpx 36rpx 0;
}

.row {
  display: flex;
  align-items: center;
  margin-bottom: 30rpx;
}

.input {
  flex: 1;
  height: 88rpx;
  padding: 0 24rpx;
  border: 2rpx solid #e0e0e0;
  border-radius: 8rpx;
  font-size: 28rpx;
  background: #fff;
  box-sizing: border-box;
}

.phone-input {
  flex: none;
  width: 62%;
}

.ph {
  color: #bbbbbb;
}

.code-btn {
  flex: none;
  width: 220rpx;
  margin-left: 20rpx;
  height: 88rpx;
  line-height: 88rpx;
  padding: 0;
  font-size: 28rpx;
  color: #fff;
  background: $hm-success;
  border-radius: 8rpx;

  &[disabled] {
    background: #b7e6a6;
    color: #fff;
  }
}

.tips {
  font-size: 24rpx;
  color: $hm-text-light;
  text-align: center;
  margin: 6rpx 0 30rpx;
}

.login-btn {
  height: 88rpx;
  line-height: 88rpx;
  padding: 0;
  font-size: 32rpx;
  color: #fff;
  background: $hm-primary;
  border-radius: 8rpx;
  letter-spacing: 8rpx;
}

.password-link {
  margin-top: 24rpx;
  text-align: right;
  font-size: 26rpx;
  color: #4a6edb;
  text-decoration: underline;
}

.agreement {
  margin-top: auto;
  padding: 40rpx 36rpx calc(40rpx + env(safe-area-inset-bottom));
  display: flex;
  align-items: flex-start;
}

.cb {
  flex: none;
  width: 36rpx;
  height: 36rpx;
  border: 2rpx solid #cccccc;
  border-radius: 50%;
  margin-right: 16rpx;
  margin-top: 4rpx;
  display: flex;
  align-items: center;
  justify-content: center;
}

.cb.on {
  border-color: $hm-primary;
  background: $hm-primary;
}

.cb-icon {
  color: #fff;
  font-size: 24rpx;
  line-height: 1;
}

.agreement-text {
  font-size: 22rpx;
  color: #666666;
  line-height: 1.6;
}
</style>
