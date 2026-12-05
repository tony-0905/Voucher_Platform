<template>
  <view class="page">
    <NavBar title="搜索商户" />

    <view class="search-bar">
      <input
        v-model="keyword"
        class="search-input"
        placeholder="请输入商户名"
        confirm-type="search"
        @confirm="doSearch"
      />
      <button class="search-btn" @click="doSearch">搜索</button>
    </view>

    <ShopCard v-for="shop in results" :key="shop.id" :shop="shop" @click="onSelect(shop)" />

    <view v-if="loading" class="hm-loading">搜索中...</view>
    <view v-else-if="searched && !results.length" class="hm-empty">
      <text class="hm-empty-icon">🔍</text>
      <text>没有找到相关商户</text>
    </view>
  </view>
</template>

<script setup lang="ts">
import { ref } from 'vue'
import { onLoad } from '@dcloudio/uni-app'
import NavBar from '@/components/NavBar.vue'
import ShopCard from '@/components/ShopCard.vue'
import type { Shop } from '@/types'
import { searchShops } from '@/api/shop'

const keyword = ref('')
const results = ref<Shop[]>([])
const loading = ref(false)
const searched = ref(false)
const selectMode = ref(false)

onLoad((query) => {
  selectMode.value = query?.mode === 'select'
  if (query?.keyword) {
    keyword.value = decodeURIComponent(query.keyword as string)
    doSearch()
  }
})

async function doSearch() {
  const name = keyword.value.trim()
  if (!name) {
    uni.showToast({ title: '请输入商户名', icon: 'none' })
    return
  }
  loading.value = true
  try {
    results.value = await searchShops(name, 1)
    searched.value = true
  } catch (e) {
    // 已统一提示
  } finally {
    loading.value = false
  }
}

function onSelect(shop: Shop) {
  if (selectMode.value) {
    uni.$emit('hmdp:selectShop', { id: shop.id, name: shop.name })
    uni.navigateBack()
    return
  }
  uni.navigateTo({ url: `/pages/shop/detail?id=${shop.id}` })
}
</script>

<style scoped lang="scss">
.search-bar {
  display: flex;
  align-items: center;
  padding: 20rpx 24rpx;
  background: #fff;
  margin-bottom: 20rpx;
}

.search-input {
  flex: 1;
  height: 72rpx;
  background: #f5f5f5;
  border-radius: 36rpx;
  padding: 0 28rpx;
  font-size: 28rpx;
}

.search-btn {
  flex: none;
  margin-left: 20rpx;
  height: 72rpx;
  line-height: 72rpx;
  padding: 0 32rpx;
  font-size: 28rpx;
  color: #fff;
  background: $hm-primary;
  border-radius: 36rpx;
}
</style>
