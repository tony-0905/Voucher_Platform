import { request } from '@/utils/request'
import type { UserDTO } from '@/types'

export function followUser(id: number, isFollow: boolean) {
  return request<unknown>({ url: `/follow/${id}/${isFollow}`, method: 'PUT' })
}

export function isFollowed(id: number) {
  return request<boolean>({ url: `/follow/or/not/${id}` })
}

export function getCommonFollows(id: number) {
  return request<UserDTO[]>({ url: `/follow/common/${id}` })
}
