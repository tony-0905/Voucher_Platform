import { request } from '@/utils/request'
import type { Shop, ShopType } from '@/types'

export function getShopTypes() {
  return request<ShopType[]>({ url: '/shop-type/list' })
}

export function getShopById(id: number) {
  return request<Shop>({ url: `/shop/${id}` })
}

export interface ShopQuery {
  typeId: number | string
  current?: number
  x?: number
  y?: number
}

export function getShopsByType(query: ShopQuery) {
  const parts = [
    `typeId=${encodeURIComponent(String(query.typeId))}`,
    `current=${query.current || 1}`,
  ]
  if (query.x !== undefined && query.y !== undefined) {
    parts.push(`x=${query.x}`, `y=${query.y}`)
  }
  return request<Shop[]>({ url: `/shop/of/type?${parts.join('&')}` })
}

export function searchShops(name: string, current = 1) {
  return request<Shop[]>({
    url: `/shop/of/name?name=${encodeURIComponent(name)}&current=${current}`,
  })
}
