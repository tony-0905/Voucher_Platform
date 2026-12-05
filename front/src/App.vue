<script setup lang="ts">
import { onLaunch } from '@dcloudio/uni-app'
import { isLoggedIn } from '@/utils/auth'

onLaunch(() => {
  if (!isLoggedIn()) {
    uni.reLaunch({ url: '/pages/login/index' })
  }
})
</script>

<style lang="scss">
page {
  background-color: $hm-bg;
  color: $hm-text-main;
  font-size: 28rpx;
  font-family: -apple-system, BlinkMacSystemFont, 'Helvetica Neue', 'PingFang SC',
    'Microsoft YaHei', sans-serif;
}

button::after {
  border: none;
}

.hm-card {
  background: $hm-card;
  border-radius: 16rpx;
  overflow: hidden;
}

.hm-empty {
  padding: 120rpx 40rpx;
  text-align: center;
  color: $hm-text-light;
  font-size: 28rpx;
  line-height: 1.8;

  .hm-empty-icon {
    display: block;
    font-size: 96rpx;
    margin-bottom: 24rpx;
  }
}

.hm-loading {
  padding: 30rpx;
  text-align: center;
  color: $hm-text-light;
  font-size: 26rpx;
}
</style>
