import { request } from '@/utils/request'
import type { Voucher } from '@/types'

export function getVouchersOfShop(shopId: number) {
  return request<Voucher[]>({ url: `/voucher/list/${shopId}` })
}

export function seckillVoucher(voucherId: number) {
  return request<unknown>({ url: `/voucher-order/seckill/${voucherId}`, method: 'POST' })
}
