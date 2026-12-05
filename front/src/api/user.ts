import { request } from '@/utils/request'
import type { UserDTO, UserInfo } from '@/types'

export function sendCode(phone: string) {
  return request<unknown>({
    url: `/user/code?phone=${encodeURIComponent(phone)}`,
    method: 'POST',
  })
}

export function login(phone: string, code: string) {
  return request<string>({
    url: '/user/login',
    method: 'POST',
    data: { phone, code },
  })
}

export function logout() {
  return request<unknown>({ url: '/user/logout', method: 'POST' })
}

export function getMe() {
  return request<UserDTO>({ url: '/user/me' })
}

export function getUser(id: number) {
  return request<UserDTO>({ url: `/user/${id}` })
}

export function getUserInfo(id: number) {
  return request<UserInfo>({ url: `/user/info/${id}` })
}

export function sign() {
  return request<unknown>({ url: '/user/sign', method: 'POST' })
}

export function signCount() {
  return request<number>({ url: '/user/sign/count' })
}
