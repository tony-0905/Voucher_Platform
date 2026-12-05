<template>
  <view class="page">
    <NavBar :title="typeName">
      <template #right>
        <text class="nav-search" @click="goSearch">🔍</text>
      </template>
    </NavBar>

    <view class="filter-bar">
      <view
        v-for="tab in tabs"
        :key="tab.key"
        class="filter-item"
        :class="{ active: sortMode === tab.key }"
        @click="onSort(tab.key)"
      >
        <text>{{ tab.label }}</text>
        <text class="filter-arrow">▾</text>
      </view>
    </view>

    <ShopCard v-for="shop in shops" :key="shop.id" :shop="shop" @click="goDetail(shop)" />

    <view v-if="loading" class="hm-loading">加载中...</view>
    <view v-else-if="!shops.length" class="hm-empty">
      <text class="hm-empty-icon">🏪</text>
      <text>该分类下暂无商户</text>
    </view>
    <view v-else-if="!hasMore" class="hm-loading">— 到底啦 —</view>
  </view>
</template>

<script setup lang="ts">
import { ref } from 'vue'
import { onLoad, onReachBottom } from '@dcloudio/uni-app'
import NavBar from '@/components/NavBar.vue'
import ShopCard from '@/components/ShopCard.vue'
import type { Shop } from '@/types'
import { getShopsByType } from '@/api/shop'

type SortMode = 'default' | 'distance' | 'sold' | 'score'

const tabs: Array<{ key: SortMode; label: string }> = [
  { key: 'default', label: '综合' },
  { key: 'distance', label: '距离' },
  { key: 'sold', label: '人气' },
  { key: 'score', label: '评分' },
]

const typeId = ref('')
const typeName = ref('商户列表')
const shops = ref<Shop[]>([])
const current = ref(1)
const hasMore = ref(true)
const loading = ref(false)
const sortMode = ref<SortMode>('default')
const coords = ref<{ x: number; y: number } | null>(null)

onLoad((query) => {
  typeId.value = (query?.typeId as string) || ''
  if (query?.name) {
    typeName.value = decodeURIComponent(query.name as string)
  }
  load(true)
})

async function load(reset: boolean) {
  if (loading.value) return
  if (!reset && !hasMore.value) return
  loading.value = true
  try {
    const list = await getShopsByType({
      typeId: typeId.value,
      current: current.value,
      ...(coords.value ? { x: coords.value.x, y: coords.value.y } : {}),
    })
    shops.value = reset ? list : shops.value.concat(list)
    hasMore.value = list.length >= 5
    applyLocalSort()
  } catch (e) {
    // 已统一提示
  } finally {
    loading.value = false
  }
}

function applyLocalSort() {
  if (sortMode.value === 'sold') {
    shops.value = [...shops.value].sort((a, b) => (b.sold || 0) - (a.sold || 0))
  }
  if (sortMode.value === 'score') {
    shops.value = [...shops.value].sort((a, b) => (b.score || 0) - (a.score || 0))
  }
}

async function onSort(key: SortMode) {
  if (key === 'distance') {
    try {
      const location = await new Promise<{ longitude: number; latitude: number }>(
        (resolve, reject) => {
          uni.getLocation({
            type: 'gcj02',
            success: (res) =>
              resolve(res as unknown as { longitude: number; latitude: number }),
            fail: reject,
          })
        }
      )
      coords.value = { x: location.longitude, y: location.latitude }
    } catch (e) {
      uni.showToast({ title: '获取定位失败，请检查定位权限', icon: 'none' })
      return
    }
  }
  sortMode.value = key
  current.value = 1
  hasMore.value = true
  await load(true)
}

function goSearch() {
  uni.navigateTo({ url: '/pages/shop/search' })
}

function goDetail(shop: Shop) {
  uni.navigateTo({ url: `/pages/shop/detail?id=${shop.id}` })
}

onReachBottom(() => {
  if (!hasMore.value || loading.value) return
  current.value += 1
  load(false)
})
</script>

<style scoped lang="scss">
.page {
  padding-bottom: 40rpx;
}

.nav-search {
  font-size: 36rpx;
}

.filter-bar {
  display: flex;
  background: #fff;
  padding: 20rpx 0;
  margin-bottom: 20rpx;
}

.filter-item {
  flex: 1;
  display: flex;
  align-items: center;
  justify-content: center;
  font-size: 28rpx;
  color: $hm-text-sub;
}

.filter-item.active {
  color: $hm-primary;
  font-weight: 600;
}

.filter-arrow {
  font-size: 22rpx;
  margin-left: 6rpx;
}
</style>
